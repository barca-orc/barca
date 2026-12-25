//! What a successful run records of the results its steps resolved to (#1387).
//!
//! A key the run computed has its row. A key it took from the cache has none, and a node its
//! freshness proof covered was never expanded into keys at all, so nothing here may cost a row
//! or a lookup per such key. What is recorded instead (`barca_db::db::resolutions`):
//!
//! - the metadata generation when the run opened. A cached key resolved to the newest
//!   successful result of its step at that generation: that is what a proof asserts of a
//!   fresh node, and what most cache hits are;
//! - the exceptions, the keys that resolved to another result (a return to earlier code hits
//!   an older one; a result another run wrote while this one ran is newer than the
//!   generation). For a node the proof covered they are the proof's own (`Proof::selected`);
//!   for a key the run decided through the cache they are found here, one lookup for every
//!   `LOOKUP_WINDOW` keys the run already looked up one by one. The proofs' publication
//!   (`Incremental::save`) needs the same lookup of the same keys, so it is made once and
//!   handed over (`Incremental::hold_older`);
//! - each partitioned node's number of keys and the name of its key set: of the keys its
//!   `partitions([...])` declares, of its partition source's output, or of the keys the run
//!   decided when it decided every one. A name costs a digest of the declared keys, or
//!   nothing (a source's membership hash is in its proof). The keys themselves are read only
//!   by the one run that has to store them (`barca_db::db::resolutions::KeysFrom`);
//! - for a run without proofs (a `--partition` selection, a refresh), the keys it decided.
//!
//! The body is stored once for all the runs that have the same one, so a warm run adds two
//! values to its own row.

use crate::incremental::{Incremental, LOOKUP_WINDOW, latest_rows};
use barca_db::db::resolutions::{KeysFrom, Resolution};
use barca_decide::cache::CacheReader;
use barca_decide::recover::base_of;
use barca_model::BarcaError;
use barca_model::dag::Dag;
use barca_model::model::{PartitionSpec, PartitionValue};
use barca_model::resolutions::{Selected, Set, key_of, keys_name, source_keys_name};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

/// What a key the run took from the cache at `hash` records, given the newest result of its
/// step now (its row and run hash), for a run that opened at generation `from`.
#[derive(Debug, PartialEq, Eq)]
enum Hit {
    /// The newest result when the run opened: nothing is recorded.
    Newest,
    /// Another one: what the set says of the key.
    Selected(String),
    /// The newest result is at another run hash and was written after the run opened: the
    /// newest one at `hash` has to be looked up.
    Ask,
}

fn hit(hash: &str, newest: Option<(i64, &str)>, from: i64) -> Hit {
    let plain = || {
        Hit::Selected(
            Selected {
                run_hash: hash,
                row: None,
            }
            .encode(),
        )
    };
    match newest {
        Some((row, last)) if last == hash && row <= from => Hit::Newest,
        // Another run wrote it while this one ran: a later reader finds it by its row, never
        // by "the newest at this run hash", which a later refresh changes.
        Some((row, last)) if last == hash => Hit::Selected(
            Selected {
                run_hash: hash,
                row: Some(row),
            }
            .encode(),
        ),
        Some((row, _)) if row > from => Hit::Ask,
        // An older result than the newest, or one this lookup does not see.
        Some(_) | None => plain(),
    }
}

/// The exceptions among `decided` (cached steps of the run, with the run hash in `hashes`),
/// by step id, and the steps whose newest result is at another run hash.
async fn exceptions(
    cache: &CacheReader,
    decided: &[&String],
    hashes: &HashMap<String, String>,
    from: i64,
) -> Result<(Vec<(String, String)>, HashSet<String>), BarcaError> {
    let mut selected = Vec::new();
    let mut older = HashSet::new();
    let mut ask: Vec<String> = Vec::new();
    for window in decided.chunks(LOOKUP_WINDOW) {
        let ids: Vec<String> = window.iter().map(|id| (*id).clone()).collect();
        let newest =
            latest_rows(cache, &ids, i64::MAX, &HashMap::new(), &mut HashSet::new()).await?;
        for id in ids {
            let hash = &hashes[&id];
            let newest = newest.get(&id).map(|(row, last, _)| (*row, last.as_str()));
            if newest.is_some_and(|(_, last)| last != hash) {
                older.insert(id.clone());
            }
            match hit(hash, newest, from) {
                Hit::Newest => {}
                Hit::Selected(text) => selected.push((id, text)),
                Hit::Ask => ask.push(id),
            }
        }
    }
    // Rare: a step two other runs wrote while this one ran, one of them at the run's hash.
    for window in ask.chunks(LOOKUP_WINDOW) {
        let named: HashMap<String, String> = window
            .iter()
            .map(|id| (id.clone(), hashes[id].clone()))
            .collect();
        let found = latest_rows(cache, window, i64::MAX, &named, &mut HashSet::new()).await?;
        for id in window {
            let run_hash = hashes[id].as_str();
            let row = found.get(id).map(|(row, _, _)| *row).filter(|r| *r > from);
            selected.push((id.clone(), Selected { run_hash, row }.encode()));
        }
    }
    Ok((selected, older))
}

/// The key set of the partitioned node `base` with `count` keys: its name and where its
/// keys are. `None` when the run cannot tell which keys the node had.
fn members<'a>(
    dag: &'a Dag,
    incremental: &Incremental,
    base: &str,
    count: usize,
    decided: &mut Option<HashMap<&'a str, Vec<&'a str>>>,
    hashes: &'a HashMap<String, String>,
) -> Option<(String, KeysFrom<'a>)> {
    let node = dag.get_node(base)?;
    if node.decl.partitions.len() == 1 {
        let (dim, spec) = node.decl.partitions.iter().next()?;
        if let Some((_, source)) = incremental.key_source(dag, base) {
            if source.count == count && source.valid() {
                return Some((
                    format!("{}:{dim}", source_keys_name(&source.membership_hash)),
                    KeysFrom::Source(dim.clone(), source.clone()),
                ));
            }
        } else if let PartitionSpec::Static { values } = spec
            && values.len() == count
        {
            let name = keys_name(std::iter::once(Cow::Borrowed(dim.as_str())).chain(
                values.iter().map(|value| match value {
                    PartitionValue::Str(text) => Cow::Borrowed(text.as_str()),
                    PartitionValue::Int(_) => Cow::Owned(value.text()),
                }),
            ));
            return Some((name, KeysFrom::Declared(dim.clone(), values)));
        }
    }
    // The run decided every key of the node: they are the node's keys.
    let decided = decided.get_or_insert_with(|| {
        let mut by_base: HashMap<&str, Vec<&str>> = HashMap::new();
        for id in hashes.keys() {
            let base = base_of(id);
            if id.len() > base.len() {
                by_base.entry(base).or_default().push(key_of(base, id));
            }
        }
        by_base
    });
    let keys = decided.get_mut(base).filter(|keys| keys.len() == count)?;
    keys.sort_unstable();
    Some((
        keys_name(std::iter::once("").chain(keys.iter().copied())),
        KeysFrom::Listed(keys.iter().map(|key| (*key).to_owned()).collect()),
    ))
}

/// The record of a run that opened at generation `from`, decided `hashes` (step id to run
/// hash) and took `cached` of them from the cache. `None` when the run's proofs do not cover
/// its plan (it stopped early): nothing is recorded then.
pub(crate) async fn record<'a>(
    cfg: &barca_model::config::ResolvedConfig,
    dag: &'a Dag,
    from: i64,
    incremental: Option<&Incremental>,
    hashes: &'a HashMap<String, String>,
    cached: &HashSet<String>,
) -> Result<Option<Resolution<'a>>, BarcaError> {
    let mut set = Set::new();
    let mut key_sets: Vec<(String, KeysFrom<'a>)> = Vec::new();
    match incremental {
        Some(incremental) => {
            let Some(nodes) = incremental.resolved() else {
                return Ok(None);
            };
            let mut decided = None;
            let mut named: HashSet<String> = HashSet::new();
            for (base, count, fresh) in nodes {
                let node = set.nodes.entry(base.to_owned()).or_default();
                if dag
                    .get_node(base)
                    .is_some_and(|n| !n.decl.partitions.is_empty())
                {
                    node.keys = Some(count as u64);
                    if let Some((name, from)) =
                        members(dag, incremental, base, count, &mut decided, hashes)
                    {
                        if named.insert(name.clone()) {
                            key_sets.push((name.clone(), from));
                        }
                        node.members = Some(name);
                    }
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
        None => listed(&mut set, hashes),
    }
    let decided: Vec<&String> = cached
        .iter()
        .filter(|id| hashes.contains_key(*id))
        .collect();
    if !decided.is_empty() {
        let cache = CacheReader::for_config(cfg).await?;
        let (selected, older) = exceptions(&cache, &decided, hashes, from).await?;
        for (id, text) in selected {
            let base = base_of(&id);
            set.nodes
                .entry(base.to_owned())
                .or_default()
                .selected
                .insert(key_of(base, &id).to_owned(), text);
        }
        if let Some(incremental) = incremental {
            incremental.hold_older(older);
        }
    }
    let (digest, body) = set.encode();
    Ok(Some(Resolution {
        from,
        digest,
        body,
        key_sets,
    }))
}

/// The nodes of a run without proofs: every step id of `hashes`, the keys of a partitioned
/// node sorted.
fn listed(set: &mut Set, hashes: &HashMap<String, String>) {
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

#[cfg(test)]
mod tests;
