//! Whether a key has a path to a requested target that does not stop at a pin.
use super::Snapshot;
use barca_model::{BarcaError, PartitionKey, dag::Dag};
use std::collections::{HashMap, HashSet};

/// Graph-sized traversal state, reusable across ordinal domain windows. Pin membership is
/// read from the request snapshot. Memoization covers only the current key's graph walk.
pub struct Demand<'a> {
    dag: &'a Dag,
    targets: HashSet<&'a str>,
    pins: &'a Snapshot,
    relevant: HashSet<String>,
    memo: HashMap<String, bool>,
}

impl<'a> Demand<'a> {
    pub fn new(dag: &'a Dag, targets: &[&'a str], pins: &'a Snapshot) -> Self {
        let mut relevant = HashSet::new();
        let mut pending: Vec<String> = targets.iter().map(|id| id.to_string()).collect();
        while let Some(id) = pending.pop() {
            if relevant.insert(id.clone()) {
                pending.extend(dag.upstream(&id).into_iter().map(str::to_string));
            }
        }
        Self {
            dag,
            targets: targets.iter().copied().collect(),
            pins,
            relevant,
            memo: HashMap::new(),
        }
    }

    /// A key is needed if a requested target reads it through an unpinned path. A downstream
    /// dimension absent from this key may fan out to unpinned keys and is kept conservatively.
    pub fn needed(&mut self, id: &str, key: &PartitionKey) -> Result<bool, BarcaError> {
        self.memo.clear();
        self.walk(id, key)
    }

    fn walk(&mut self, id: &str, key: &PartitionKey) -> Result<bool, BarcaError> {
        let display = key.display_id(id);
        if let Some(needed) = self.memo.get(&display) {
            return Ok(*needed);
        }
        let mut needed = self.targets.contains(id);
        if !needed {
            for down in self.dag.downstream(id) {
                if !self.relevant.contains(down) {
                    continue;
                }
                let node = self.dag.get_node(down).expect("downstream node exists");
                if !node.decl.partitions.keys().all(|dim| key.contains_key(dim)) {
                    needed = true;
                    break;
                }
                let projected = PartitionKey::from_iter(
                    node.decl
                        .partitions
                        .keys()
                        .map(|dim| (dim.clone(), key[dim].clone())),
                );
                if self.pins.get(&projected.display_id(down))?.is_none()
                    && self.walk(down, &projected)?
                {
                    needed = true;
                    break;
                }
            }
        }
        self.memo.insert(display, needed);
        Ok(needed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn demand_keeps_only_the_current_coordinates_and_respects_other_paths() {
        let dag = barca_python::link::build(
            &barca_python::parse::extract_nodes(
                r#"
from barca import asset, collect, partitions
@asset(partitions={"k": partitions(["a"])})
def raw(k: str) -> int:
    return 1
@asset(partitions={"k": partitions(["a"])}, inputs={"raw": raw})
def mid(k: str, raw: int) -> int:
    return raw
@asset(partitions={"k": partitions(["a"])}, inputs={"mid": mid})
def end(k: str, mid: int) -> int:
    return mid
@asset(partitions={"zone": partitions(["x"])}, inputs={"raw": collect(raw)})
def other(zone: str, raw: dict) -> int:
    return len(raw)
"#,
                "p.py",
            )
            .unwrap(),
        )
        .unwrap();
        let database = libsql::Builder::new_local(":memory:")
            .build()
            .await
            .unwrap();
        let connection = database.connect().unwrap();
        connection.execute_batch("CREATE TABLE asset_pins (node_id TEXT PRIMARY KEY, run_hash TEXT, pinned_at TEXT, pinned_by TEXT, reason TEXT); BEGIN;").await.unwrap();
        for ordinal in (0..10_000).step_by(2) {
            connection
                .execute(
                    "INSERT INTO asset_pins VALUES (?1, 'chosen', 'when', NULL, NULL)",
                    [format!("p.py:mid[k={ordinal}]")],
                )
                .await
                .unwrap();
        }
        connection.execute_batch("COMMIT").await.unwrap();
        let pins = Snapshot::read(&connection).await.unwrap();
        let mut demand = Demand::new(&dag, &["p.py:end"], &pins);
        for ordinal in 0..10_000 {
            let key = barca_model::StepId::parse(&format!("p.py:raw[k={ordinal}]")).partition;
            assert_eq!(demand.needed("p.py:raw", &key).unwrap(), ordinal % 2 != 0);
            assert!(demand.memo.len() <= 3);
            // A pinned key is itself needed when it supplies the target: only its inputs stop.
            assert!(demand.needed("p.py:mid", &key).unwrap());
        }
        let domain = crate::source_domain::SourceDomain::new(vec![(
            "k".into(),
            std::sync::Arc::new(
                crate::source_index::SourceIndex::from_keys((0..10_000).map(|at| at.to_string()))
                    .unwrap(),
            ),
        )])
        .unwrap();
        let selected = domain
            .select(|key| key["k"].parse::<usize>().unwrap() % 3 == 0)
            .unwrap();
        let needed = selected
            .select_result(|key| demand.needed("p.py:raw", key))
            .unwrap();
        assert_eq!(needed.len(), 1667);
        assert_eq!(needed.projected_from(&selected, 0..4).unwrap(), 0..2);
        assert_eq!(needed.key(1666).unwrap()["k"], "9999");
        let key = barca_model::StepId::parse("p.py:raw[k=0]").partition;
        let mut multiple = Demand::new(&dag, &["p.py:end", "p.py:other"], &pins);
        assert!(multiple.needed("p.py:raw", &key).unwrap());
    }
}
