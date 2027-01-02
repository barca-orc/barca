//! The cache size limit (`barca-store`'s `gc`) as the hosts call it. Eviction keeps the
//! current result of a sensor or `freshness=Manual` node, and `barca-store` does not read Python: the two
//! entry points the hosts call that evict are here, handing gc the frontend's reader. The rest
//! is `barca_store::gc` as it is.

pub use barca_store::gc::*;

use crate::BarcaError;
use crate::config::ResolvedConfig;

/// `barca gc`: evict now ([`barca_store::gc::gc`]).
pub async fn gc(cfg: &ResolvedConfig, opts: &GcOptions) -> Result<GcResult, BarcaError> {
    barca_store::gc::gc(cfg, opts, crate::submitted::retained_nodes::<false>).await
}

/// `serve`'s minute checkpoint ([`barca_store::gc::checkpoint`]).
pub async fn checkpoint(cfg: &ResolvedConfig) -> Option<CacheReport> {
    barca_store::gc::checkpoint(cfg, crate::submitted::retained_nodes::<true>).await
}
