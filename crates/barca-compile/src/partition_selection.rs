//! The value of `--partition`: which keys it names and whether a key is among them. A leaf, so
//! the planner ([`crate::planner`]) can expand only the selected keys without depending on
//! [`crate::selection`], which narrows the plan it produces and re-exports this type.

use barca_model::model::PartitionKey;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// The keys `--partition` selects: a rectangular dimension filter or exact combinations.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PartitionSelection {
    pub dimensions: BTreeMap<String, BTreeSet<String>>,
    pub(crate) exact_keys: Option<Vec<BTreeMap<String, String>>>,
    /// `--with-upstream`: the run may execute steps outside the selection that the selected
    /// keys of a target need (the other keys of a node in [`Self::whole`], a fan-in). Without
    /// it those steps may only be cache hits (`barca_decide::predict`'s check).
    pub with_upstream: bool,
    /// The nodes the selected keys of a target read, the target included
    /// ([`Self::scoped_to`]). Empty until a selection is scoped to a run's targets.
    pub(crate) needed: BTreeSet<String>,
    /// The nodes of `needed` with a selected dimension that one of them reads across keys (a
    /// `collect()`, an input partitioned differently, or one that lacks a selected key of its
    /// reader): planned over every key, as without
    /// the flag, because a result computed from some of their keys would be a different one.
    pub(crate) whole: BTreeSet<String>,
}

const USAGE: &str = "Use --partition region=emea,amer (one dimension, comma-separated values) or a \
     JSON object for compound keys: --partition '{\"region\": \"emea\", \"day\": \"2026-10-14\"}'";

impl PartitionSelection {
    /// Parse the `--partition` argument.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let raw = raw.trim();
        if raw.starts_with('[') {
            return Self::parse_exact(raw).map_err(|error| format!("{error}\n{USAGE}"));
        }
        let mut dims: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        if raw.starts_with('{') {
            let parsed: serde_json::Value = serde_json::from_str(raw)
                .map_err(|e| format!("--partition: not a JSON object ({e}).\n{USAGE}"))?;
            let serde_json::Value::Object(obj) = parsed else {
                return Err(format!("--partition: not a JSON object.\n{USAGE}"));
            };
            for (dim, value) in obj {
                let values: Vec<serde_json::Value> = match value {
                    serde_json::Value::Array(items) => items,
                    other => vec![other],
                };
                let entry = dims.entry(dim.clone()).or_default();
                for v in values {
                    entry.insert(match v {
                        serde_json::Value::String(s) => s,
                        serde_json::Value::Number(n) => n.to_string(),
                        other => {
                            return Err(format!(
                                "--partition: '{dim}' must be a string, a number or a list of \
                                 them, not {other}.\n{USAGE}"
                            ));
                        }
                    });
                }
            }
        } else {
            let Some((dim, values)) = raw.split_once('=') else {
                return Err(format!(
                    "--partition: expected DIMENSION=VALUE[,VALUE...], got '{raw}'.\n{USAGE}"
                ));
            };
            let entry = dims.entry(dim.trim().to_string()).or_default();
            for v in values.split(',').map(str::trim).filter(|v| !v.is_empty()) {
                entry.insert(v.to_string());
            }
        }
        if let Some((dim, _)) = dims
            .iter()
            .find(|(dim, values)| dim.is_empty() || values.is_empty())
        {
            return Err(if dim.is_empty() {
                format!("--partition: a dimension name is missing.\n{USAGE}")
            } else {
                format!("--partition: no value given for '{dim}'.\n{USAGE}")
            });
        }
        if dims.is_empty() {
            return Err(format!("--partition: nothing selected.\n{USAGE}"));
        }
        Ok(Self {
            dimensions: dims,
            exact_keys: None,
            ..Self::default()
        })
    }

    /// Exact coordinate tuples, when this selection is not a rectangular filter.
    /// Readers can enumerate a sparse selection without expanding its cross-product.
    pub fn exact_keys(&self) -> Option<&[BTreeMap<String, String>]> {
        self.exact_keys.as_deref()
    }

    /// Preserve tuples in queued requests; legacy rectangular selections remain objects.
    pub fn to_json(&self) -> serde_json::Value {
        match &self.exact_keys {
            Some(keys) => serde_json::json!(keys),
            None => serde_json::json!(self.dimensions),
        }
    }

    fn parse_exact(raw: &str) -> Result<Self, String> {
        let entries: Vec<serde_json::Value> = serde_json::from_str(raw)
            .map_err(|e| format!("--partition: not a JSON key list ({e})."))?;
        if entries.is_empty() {
            return Err("--partition: nothing selected.".into());
        }
        let mut dimensions: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut keys = BTreeSet::new();
        let mut names = None;
        for entry in entries {
            let serde_json::Value::Object(obj) = entry else {
                return Err("--partition: each exact key must be a JSON object.".into());
            };
            if obj.is_empty() || obj.keys().any(|d| d.is_empty()) {
                return Err("--partition: each exact key needs named dimensions.".into());
            }
            let current: BTreeSet<String> = obj.keys().cloned().collect();
            if names.as_ref().is_some_and(|expected| expected != &current) {
                return Err("--partition: exact keys must name the same dimensions.".into());
            }
            names = Some(current);
            let mut key = BTreeMap::new();
            for (dim, value) in obj {
                let value = match value {
                    serde_json::Value::String(s) => s,
                    serde_json::Value::Number(n) => n.to_string(),
                    _ => {
                        return Err(format!(
                            "--partition: exact key '{dim}' must be a string or number."
                        ));
                    }
                };
                dimensions
                    .entry(dim.clone())
                    .or_default()
                    .insert(value.clone());
                key.insert(dim, value);
            }
            keys.insert(key);
        }
        Ok(Self {
            dimensions,
            exact_keys: Some(keys.into_iter().collect()),
            ..Self::default()
        })
    }

    /// Narrow a replay to one step's key without dropping filters on dimensions that
    /// step does not have. Sparse tuples stay correlated instead of becoming a cross-product.
    pub fn narrowed_to(&self, key: &PartitionKey) -> Result<Self, String> {
        if !self.matches(key) {
            return Err("the recorded step is outside the original partition selection".into());
        }
        if let Some(keys) = &self.exact_keys {
            let selected: Vec<_> = keys
                .iter()
                .filter(|selected| {
                    selected
                        .iter()
                        .all(|(dim, value)| key.get(dim).is_none_or(|v| v == value))
                })
                .map(|selected| {
                    let mut selected = selected.clone();
                    selected.extend(key.to_map());
                    selected
                })
                .collect();
            return Self::parse(
                &serde_json::to_string(&selected).expect("partition keys are JSON"),
            )
            .map(|narrowed| Self {
                with_upstream: self.with_upstream,
                ..narrowed
            });
        }
        let mut narrowed = self.clone();
        for (dim, value) in key {
            narrowed
                .dimensions
                .insert(dim.clone(), BTreeSet::from([value.clone()]));
        }
        Ok(narrowed)
    }

    /// Whether `key` is selected: each named dimension that `key` has holds one of its listed
    /// values. Dimensions the key does not have are not checked, so a key with none of them
    /// matches; [`Self::apply`] narrows only nodes that have at least one.
    pub fn matches(&self, key: &PartitionKey) -> bool {
        match &self.exact_keys {
            // Parsed keys are sorted and have identical dimension names. Full keys use a
            // logarithmic lookup, even for thousands of scattered failures.
            Some(keys) if self.dimensions.keys().all(|d| key.contains_key(d)) => keys
                .binary_search_by(|selected| {
                    selected
                        .iter()
                        .map(|(d, v)| v.cmp(&key[d]))
                        .find(|order| !order.is_eq())
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .is_ok(),
            Some(keys) => keys.iter().any(|selected| {
                selected
                    .iter()
                    .all(|(dim, value)| key.get(dim).is_none_or(|v| v == value))
            }),
            None => self
                .dimensions
                .iter()
                .all(|(dim, values)| key.get(dim).is_none_or(|v| values.contains(v))),
        }
    }

    /// The planner's pre-filter for one node's static dimensions (dimension → its values): when
    /// the node is narrowed, keep only the selected values of each named dimension, so that
    /// the keys left out are never built. A dimension that would be left with no value is kept
    /// whole; [`Self::apply`] then removes the node's keys.
    pub fn prefilter(&self, dims: &mut HashMap<String, Vec<String>>) {
        if !self.dimensions.keys().any(|d| dims.contains_key(d)) {
            return;
        }
        let filtered: Vec<(String, Vec<String>)> = self
            .dimensions
            .iter()
            .filter_map(|(dim, selected)| {
                let values = dims.get(dim)?;
                Some((
                    dim.clone(),
                    values
                        .iter()
                        .filter(|v| selected.contains(*v))
                        .cloned()
                        .collect(),
                ))
            })
            .collect();
        if filtered.iter().any(|(_, kept)| kept.is_empty()) {
            return;
        }
        dims.extend(filtered);
    }

    /// The rectangular pre-filter's static axis sizes, without cloning the literal keys.
    /// Empty literal axes are ignored by the planner. As with `prefilter`, if any named
    /// axis has no matching value, every axis stays whole for the later usage check.
    /// Sparse tuples keep their rectangular envelope here; `matches` still owns correlation.
    pub fn static_axis_sizes<'a>(
        &self,
        dims: &'a HashMap<String, barca_model::PartitionSpec>,
    ) -> HashMap<&'a str, usize> {
        let mut sizes = HashMap::new();
        let mut filtered = Vec::new();
        for (dim, spec) in dims {
            let barca_model::PartitionSpec::Static { values } = spec else {
                continue;
            };
            if values.is_empty() {
                continue;
            }
            sizes.insert(dim.as_str(), values.len());
            if let Some(selected) = self.dimensions.get(dim) {
                let kept = values
                    .iter()
                    .filter(|value| match value {
                        barca_model::PartitionValue::Str(value) => selected.contains(value),
                        barca_model::PartitionValue::Int(value) => {
                            selected.contains(&value.to_string())
                        }
                    })
                    .count();
                filtered.push((dim.as_str(), kept));
            }
        }
        if filtered.iter().all(|(_, kept)| *kept > 0) {
            sizes.extend(filtered);
        }
        sizes
    }

    /// Whether `node_id` is planned over every key although it has a selected dimension: the
    /// selected keys of a target read it whole ([`Self::scoped_to`]).
    pub fn whole(&self, node_id: &str) -> bool {
        self.whole.contains(node_id)
    }

    /// Whether the selected keys of a target read some node whole ([`Self::scoped_to`]).
    pub fn reads_whole(&self) -> bool {
        !self.whole.is_empty()
    }

    /// The selection as it applies to the keys of `node_id`: `None` for a node read whole.
    pub fn for_node(&self, node_id: &str) -> Option<&Self> {
        (!self.whole(node_id)).then_some(self)
    }

    /// Whether a node with these dimensions has a named dimension: it is narrowed, unless the
    /// selected keys of a target read it whole ([`Self::whole`]).
    pub(crate) fn narrows(
        &self,
        dims: &HashMap<String, barca_model::model::PartitionSpec>,
    ) -> bool {
        self.dimensions.keys().any(|d| dims.contains_key(d))
    }
}

#[cfg(test)]
mod replay_tests {
    use super::*;

    #[test]
    fn retry_retains_other_dimensions_and_sparse_correlations() {
        let (_, key) = PartitionKey::parse_from_id("p.py:regional[region=emea]");
        let rectangular =
            PartitionSelection::parse(r#"{"region":["emea","amer"],"day":["1","2"]}"#).unwrap();
        assert_eq!(
            rectangular.narrowed_to(&key).unwrap().to_json(),
            serde_json::json!({"region":["emea"],"day":["1","2"]})
        );
        let sparse = PartitionSelection::parse(
            r#"[{"region":"emea","day":"1"},{"region":"amer","day":"2"}]"#,
        )
        .unwrap();
        assert_eq!(
            sparse.narrowed_to(&key).unwrap().to_json(),
            serde_json::json!([{"region":"emea","day":"1"}])
        );
        let (_, outside) = PartitionKey::parse_from_id("p.py:regional[region=apac]");
        assert!(sparse.narrowed_to(&outside).is_err());
    }
}
