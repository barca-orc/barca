//! A node read as it is: the `Manual` node that pins itself and the asset pinned with
//! `barca pin`, as a value. [`crate::freshness`] finds and loads them and the cache decision
//! ([`crate::cache`]) reads them, so this sits below both and names no module of this crate.

use barca_compile::targets::short_name;
use barca_db::db;
use barca_model::Freshness;
use barca_model::NodeKind;
use barca_model::dag::Dag;
use barca_model::step_result::OutputRef;

/// Whether `id` pins itself: a `Manual` asset or task. Sensors are polled whenever a run needs
/// them, whatever their freshness. A partitioned node is not pinned (it is computed as before).
pub(crate) fn pins_itself(dag: &Dag, id: &str) -> bool {
    dag.get_node(id).is_some_and(|n| {
        n.decl.freshness == Freshness::Manual
            && matches!(n.kind(), NodeKind::Asset | NodeKind::Task)
            && n.decl.partitions.is_empty()
    })
}

/// A `Manual` node read as it is: its latest successful result.
#[derive(Debug, Clone)]
pub struct Pin {
    /// The run hash of that result. Nodes below hash it and the result's content hash
    /// (`output`), so a refresh of the `Manual` node that gives new bytes changes their run
    /// hashes and they are recomputed (#548).
    pub run_hash: String,
    pub(crate) output: OutputRef,
    /// Its inputs' latest results or its code differ from the ones it was computed with.
    pub(crate) stale: bool,
    pub(crate) paused: bool,
    /// Set for an asset pinned with `barca pin` (not a `Manual` node): the pin it is read by.
    pub user: Option<db::AssetPin>,
}

/// The error for a pinned asset whose pinned materialization is gone.
pub fn pin_lost(id: &str) -> String {
    let name = short_name(id);
    format!(
        "'{name}' is pinned, but its pinned materialization is no longer recorded with a \
         readable artifact\nRun `barca unpin {name}`, or pin another version \
         (`barca pin {name} --versions`)."
    )
}

/// Resolve a user pin once and replay its exact first reference across windows and retries.
/// Ordinary ledger authority cannot substitute a hit or miss for the chosen materialization.
pub(crate) async fn materialization(
    cache: Option<&barca_store::ledger::CacheReader>,
    pins: &barca_store::pins::Snapshot,
    pin: &db::AssetPin,
) -> Result<Option<OutputRef>, barca_model::BarcaError> {
    if let Some(output) = pins.materialization(pin)? {
        return Ok(Some(output));
    }
    let output = match cache {
        Some(cache) => db::success_at(cache, &pin.node_id, &pin.run_hash).await,
        None => None,
    };
    output
        .map(|output| pins.remember_materialization(pin, &output))
        .transpose()
}
