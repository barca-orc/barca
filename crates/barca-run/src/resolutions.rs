//! What a successful run records of the results its steps resolved to (#1387).
//!
//! A key the run computed has its row. A key it took from the cache has none, and a node its
//! freshness proof covered was never expanded into keys at all, so nothing here may cost a row
//! or a lookup per such key. What is recorded instead (`barca_db::db::resolutions`):
//!
//! - the metadata generation when the run opened. A cached key resolved to the newest
//!   successful result of its step at that generation: that is what a proof asserts of a
//!   fresh node, and what most cache hits are;
//! - the exceptions, the keys that resolved to an older result (a return to earlier code).
//!   For a node the proof covered they are the proof's own (`Proof::selected`); for a key the
//!   run decided through the cache they are found here, one lookup for every
//!   `LOOKUP_WINDOW` keys the run already looked up one by one;
//! - each node's number of keys, or the keys themselves when the run decided a selection.
//!
//! The body is stored once for all the runs that have the same one, so a warm run adds two
//! values to its own row.

use crate::incremental::{Incremental, LOOKUP_WINDOW, latest_many};
use barca_db::db::resolutions::Resolution;
use barca_decide::recover::base_of;
use barca_model::BarcaError;
use barca_model::dag::Dag;
use barca_model::resolutions::{Set, key_of};
use std::collections::{HashMap, HashSet};

/// The record of a run that opened at generation `from`, decided `hashes` (step id to run
/// hash) and took `cached` of them from the cache. `None` when the run's proofs do not cover
/// its plan (it stopped early): nothing is recorded then.
pub(crate) async fn record(
    cfg: &barca_model::config::ResolvedConfig,
    dag: &Dag,
    from: i64,
    incremental: Option<&Incremental>,
    hashes: &HashMap<String, String>,
    cached: &HashSet<String>,
) -> Result<Option<Resolution>, BarcaError> {
    let mut set = Set::new();
    match incremental {
        Some(incremental) => {
            let Some(nodes) = incremental.resolved() else {
                return Ok(None);
            };
            for (base, count, fresh) in nodes {
                let node = set.nodes.entry(base.to_owned()).or_default();
                if dag
                    .get_node(base)
                    .is_some_and(|n| !n.decl.partitions.is_empty())
                {
                    node.keys = Some(count as u64);
                }
                // The keys the proof kept fresh at an older result, which this run did not
                // decide again.
                for (id, hash) in fresh.into_iter().flatten() {
                    if !hashes.contains_key(id) {
                        node.selected
                            .insert(key_of(base, id).to_owned(), hash.clone());
                    }
                }
            }
        }
        // No proofs (a `--partition` selection, a refresh): every step was decided, and
        // which keys a node had is known only as the keys decided.
        None => {
            for id in hashes.keys() {
                let base = base_of(id);
                let node = set.nodes.entry(base.to_owned()).or_default();
                if id.len() > base.len() {
                    node.listed
                        .get_or_insert_with(Vec::new)
                        .push(key_of(base, id).to_owned());
                }
            }
            for node in set.nodes.values_mut() {
                if let Some(keys) = &mut node.listed {
                    keys.sort_unstable();
                }
            }
        }
    }
    let decided: Vec<String> = cached
        .iter()
        .filter(|id| hashes.contains_key(*id))
        .cloned()
        .collect();
    if !decided.is_empty() {
        let cache = barca_decide::cache::CacheReader::for_config(cfg).await?;
        for window in decided.chunks(LOOKUP_WINDOW) {
            let newest =
                latest_many(&cache, window, from, &HashMap::new(), &mut HashSet::new()).await?;
            for id in window {
                let hash = &hashes[id];
                if newest.get(id).is_none_or(|(last, _)| last != hash) {
                    let base = base_of(id);
                    set.nodes
                        .entry(base.to_owned())
                        .or_default()
                        .selected
                        .insert(key_of(base, id).to_owned(), hash.clone());
                }
            }
        }
    }
    let (digest, body) = set.encode();
    Ok(Some(Resolution { from, digest, body }))
}
