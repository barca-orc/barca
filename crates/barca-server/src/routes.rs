//! Router wiring. The router is the single API boundary — middleware (CORS,
//! auth) would layer in here. The web UI is served under `/ui/`, beside the API
//! routes rather than in front of them, so API paths stay what the contract says.

use crate::state::AppState;
use crate::{
    asset_pauses, assets, fallback, gc, inspect, ledger, pins, queue_routes, reset, runs,
    schedule_routes, state_routes, ui,
};
use axum::Router;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

/// Build the v1 API router over the given state.
pub fn router(state: AppState) -> Router {
    // The read routes answer a repeated request with `304 Not Modified` when the body would be
    // the same ([`etag`]): a poll that finds nothing changed transfers nothing.
    let reads = Router::new()
        .route("/health", get(state_routes::health))
        .route("/project", get(inspect::project))
        .route("/project/version", get(inspect::graph_version))
        .route("/plan", get(assets::plan))
        .route("/groups", get(assets::groups))
        // Inspection in the CLI's `--json` shapes.
        .route("/list", get(inspect::list))
        .route("/nodes", get(inspect::nodes))
        .route("/history", get(inspect::history))
        .route("/stats/{name}", get(inspect::stats))
        .route("/sql/views", get(inspect::sql_views))
        .route("/materializations", get(inspect::materializations))
        .route("/assets", get(assets::assets))
        .route("/assets/{name}", get(assets::asset_detail))
        .route("/assets/{name}/schema", get(assets::asset_schema))
        .route("/assets/{name}/partitions", get(inspect::partitions))
        .route(
            "/assets/{name}/partitions/grid",
            get(inspect::partition_grid),
        )
        .route("/assets/{name}/partitions/key", get(inspect::partition_key))
        .route(
            "/assets/{name}/partitions/keys",
            get(inspect::partition_keys_page),
        )
        .route(
            "/assets/{name}/partitions/overview",
            get(inspect::partition_overview),
        )
        .route("/assets/{name}/versions", get(pins::versions))
        .route("/pins", get(pins::list))
        // The run contract's reads; the middleware leaves the other methods alone.
        .route("/runs", get(runs::list).post(runs::create))
        .route("/runs/{run_id}", get(runs::detail).delete(runs::cancel))
        .route("/runs/{run_id}/replay", post(runs::replay_run))
        .route("/runs/{run_id}/logs", get(runs::logs))
        .route("/logs/{run_id}", get(inspect::logs))
        // The run queue: what waits to start, and pausing it.
        .route("/queue", get(queue_routes::get))
        .route("/queue/pause", post(queue_routes::pause))
        .route("/queue/resume", post(queue_routes::resume))
        .route("/state", get(state_routes::state))
        .route("/state/rollup", get(state_routes::rollup))
        .route("/schedule", get(schedule_routes::schedule))
        .route_layer(axum::middleware::from_fn(etag));
    Router::new()
        .merge(reads)
        .route(
            "/publish",
            post(crate::publication::publish)
                .layer(axum::extract::DefaultBodyLimit::max(32 * 1024 * 1024)),
        )
        .route("/dynamic", post(crate::dynamic::submit))
        .route("/dynamic/{revision}", get(crate::dynamic::document))
        .route("/cached", post(crate::cached::get))
        // What assets would be for values the request gives (experimental). The request
        // waits for the result; its body holds the values, under a limit of its own.
        .route(
            "/evaluate",
            post(crate::evaluate::evaluate).layer(axum::extract::DefaultBodyLimit::max(
                barca_service::evaluate::MAX_REQUEST_BYTES,
            )),
        )
        .route("/auth/status", get(crate::auth_http::status))
        .route("/auth/bootstrap", post(crate::auth_http::bootstrap))
        .route(
            "/auth/tokens",
            get(crate::auth_http::list).post(crate::auth_http::create),
        )
        .route(
            "/auth/tokens/{id}",
            axum::routing::delete(crate::auth_http::revoke),
        )
        // A query over barca's own tables (never over results or files), run by the server.
        .route("/sql/query", post(crate::sql_query::query))
        // The ledger: what a local run on another machine asks and posts (RFC-0007).
        // The body limit of a lookup and a post is the one `GET /health` reports
        // (`capabilities.ledger_post_bytes`); a client sends a larger cone or run in several
        // requests.
        .route(
            "/ledger/lookup",
            post(ledger::lookup).layer(axum::extract::DefaultBodyLimit::max(
                barca_service::ledger::POST_MAX_BYTES,
            )),
        )
        .route(
            "/ledger/refresh",
            post(ledger::refresh).layer(axum::extract::DefaultBodyLimit::max(
                barca_service::ledger::POST_MAX_BYTES,
            )),
        )
        .route(
            "/ledger/runs",
            post(ledger::post_run).layer(axum::extract::DefaultBodyLimit::max(
                barca_service::ledger::POST_MAX_BYTES,
            )),
        )
        // The rest of the run contract.
        .route("/runs/{run_id}/events", get(runs::events))
        .route("/runs/{run_id}/output", get(runs::output))
        // Pin an asset to an earlier materialization, or remove its pin.
        .route("/assets/{name}/pin", post(pins::pin).delete(pins::unpin))
        // Pin an asset to data the request body supplies (an override).
        .route(
            "/assets/{name}/pin/upload",
            post(pins::upload).layer(axum::extract::DefaultBodyLimit::max(
                barca_service::pins::MAX_UPLOAD_BYTES,
            )),
        )
        // Start the metadata database over (the old one is moved aside, never deleted).
        .route("/state/reset", post(reset::reset))
        // `barca gc`, run by the server between its own writes.
        .route("/gc", post(gc::gc))
        // A schedule id is a node id: percent-encode a `/` in it.
        .route("/schedule/{id}/pause", post(schedule_routes::pause))
        .route("/schedule/{id}/resume", post(schedule_routes::resume))
        // Paused assets: scheduled ticks skip them until resumed (`barca pause`).
        .route("/pauses", get(asset_pauses::list).post(asset_pauses::pause))
        .route("/pauses/resume", post(asset_pauses::resume))
        // Deprecated aliases of the run routes, with no scheduled removal: the Python `Client`
        // still uses them. A removal migrates `Client` first and lands in a minor release.
        .route("/run", post(runs::run_all))
        // The target takes the rest of the path, so a full node id with a directory in it
        // (`sub/pipeline.py:orders`) works with its `/` percent-encoded or not.
        .route(
            "/run/{*target}",
            post(runs::run_target).delete(runs::cancel),
        )
        .route("/get/{*target}", post(runs::get_target))
        .route("/status/{run_id}", get(runs::status))
        .route("/events/{run_id}", get(runs::events))
        // The web UI: `/` and `/ui` redirect to `ui/` (relative, so a reverse
        // proxy prefix is kept); the app and its assets live under `/ui/`.
        .route("/", get(ui::redirect_to_ui))
        .route("/ui", get(ui::redirect_to_ui))
        .route("/ui/", get(ui::index))
        .route("/ui/{*path}", get(ui::asset))
        // Everything else is a JSON 404, like the errors of the routes above.
        .fallback(fallback::no_route)
        .method_not_allowed_fallback(fallback::wrong_method)
        .layer(axum::middleware::from_fn_with_state(
            state.auth.clone(),
            crate::auth_http::authorize,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state.reads.config.clone(),
            crate::host_guard::validate,
        ))
        .layer(tower_http::compression::CompressionLayer::new())
        .with_state(state)
}

/// An `ETag` on every successful `GET` of a read route, a digest of its body, with
/// `Cache-Control: no-cache` so a browser asks again each time; a request whose
/// `If-None-Match` names the digest gets `304 Not Modified` and no body. The body is still
/// computed (the read cache makes that cheap); what is saved is sending it and parsing it.
async fn etag(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    use axum::http::{HeaderValue, Method, StatusCode, header};
    let get = request.method() == Method::GET;
    let asked = request.headers().get(header::IF_NONE_MATCH).cloned();
    let response = next.run(request).await;
    if !get || response.status() != StatusCode::OK {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, usize::MAX).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    // The first 12 bytes of the body's digest, as hex. Weak because compression may
    // encode the same JSON differently; either encoding represents the same state.
    let tag = format!("W/\"{}\"", &barca_service::hash::sha256_hex(&bytes)[..24]);
    let value = HeaderValue::from_str(&tag).expect("hex is a valid header value");
    parts.headers.insert(header::ETAG, value.clone());
    parts
        .headers
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    let matches = asked
        .as_ref()
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .map(|t| t.trim().trim_start_matches("W/"))
                .any(|t| t == tag.trim_start_matches("W/") || t == "*")
        });
    if matches {
        let mut not_modified = StatusCode::NOT_MODIFIED.into_response();
        let headers = not_modified.headers_mut();
        headers.insert(header::ETAG, value);
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        return not_modified;
    }
    Response::from_parts(parts, axum::body::Body::from(bytes))
}
