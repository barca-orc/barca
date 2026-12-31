//! Refusals a route makes before it does anything: on a `--read-only` server, and while the
//! server drains.

use crate::config::ServeConfig;
use crate::error::ApiError;
use crate::state::Lifecycle;

/// Refuse a request while the server drains before it stops: `503` with `Retry-After`
/// (`POST /state/reset`). Runs are not refused: they join the queue, which the next server
/// resumes.
pub(crate) fn refuse_if_draining(
    lifecycle: &Lifecycle,
    config: &ServeConfig,
) -> Result<(), ApiError> {
    if lifecycle.is_draining() {
        return Err(ApiError::Unavailable {
            message: "this server is shutting down: it finishes the runs in flight and \
                      accepts no new ones; retry against the server that replaces it"
                .to_string(),
            retry_after: retry_after_secs(config),
        });
    }
    Ok(())
}

/// Refuse a request for a place this server does not give (`[server] queue_first`, #1434):
/// every place but `first` is always allowed; `first` only when the setting is on. The
/// refusal is `403` and names the setting. Every route that accepts a queue place calls it
/// before it admits the run (`POST /runs`, a replay).
pub(crate) fn refuse_queue_place(
    config: &ServeConfig,
    place: barca_service::outcome::QueuePlace,
) -> Result<(), ApiError> {
    if place == barca_service::outcome::QueuePlace::First && !config.resolved.server_queue_first {
        return Err(ApiError::Forbidden(
            "this server does not accept \"queue\": \"first\" (--queue first)\nSet queue_first = \
             true under [server] in the server's barca.toml and restart it, or send the \
             request without it."
                .to_string(),
        ));
    }
    Ok(())
}

/// Refuse a request that would run or cancel work on a `--read-only` server.
pub(crate) fn refuse_if_read_only(config: &ServeConfig) -> Result<(), ApiError> {
    if config.read_only {
        return Err(ApiError::Forbidden(
            "this server is read-only (`barca serve --read-only`): it does not run or cancel work"
                .to_string(),
        ));
    }
    Ok(())
}

/// The seconds a client refused during a drain is told to wait (`Retry-After`): the drain
/// timeout, by when this server is gone and its replacement is likely up. At least 1.
pub(crate) fn retry_after_secs(config: &ServeConfig) -> u64 {
    config.resolved.drain_timeout_secs.max(1)
}

/// Versioned servers have a single writer of code and results. Legacy ledger
/// mutations and dynamic overlays have no parent snapshot to compare.
pub(crate) fn require_unmanaged() -> Result<(), ApiError> {
    if std::env::var_os("BARCA_DEPLOYMENT").is_some() {
        return Err(ApiError::Forbidden(
            "this deployment requires a snapshot and expected parent for changes".into(),
        ));
    }
    Ok(())
}
