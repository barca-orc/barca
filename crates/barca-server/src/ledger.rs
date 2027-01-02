//! The ledger routes (RFC-0007 section 3.4 "The ledger"): what a `barca get` on another
//! machine asks before it runs (`POST /ledger/lookup`, and `POST /ledger/refresh` under
//! `--refresh`) and posts after (`POST /ledger/runs`).
//! The server is the only writer of its database; a post is verified against the store before
//! anything from it is recorded. The logic is `barca_service::ledger`'s; this is its HTTP face.

use crate::error::ApiError;
use crate::guards::refuse_if_read_only;
use crate::read_cache::Reads;
use crate::state::Lifecycle;
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use barca_service::ledger::{self, HelperStat, LedgerPost, LookupRequest, Rejection};

/// The body of a ledger request, as axum read it under the route's limit (`routes`).
type Body = Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>;

/// The bytes of `body`, or why they were not read: `413` with the error envelope for a body
/// over the limit `GET /health` reports, saying how a client sends more.
fn read(body: Body, more: &str) -> Result<axum::body::Bytes, ApiError> {
    body.map_err(|rejection| {
        if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
            ApiError::TooLarge(format!(
                "the request body is over the {} bytes this route reads\n{more} GET /health \
                 reports the limit as capabilities.ledger_post_bytes.",
                ledger::POST_MAX_BYTES
            ))
        } else {
            ApiError::BadRequest(format!("the request body could not be read: {rejection}"))
        }
    })
}

/// `POST /ledger/lookup` — for each `{node_id, run_hash}`, the latest successful result the
/// ledger holds (`exists`, `path`, `format`, `size_bytes`, `digest`) or `exists: false`.
pub async fn lookup(State(reads): State<Reads>, body: Body) -> Response {
    let body = match read(body, "Ask about the pairs in several requests.") {
        Ok(body) => body,
        Err(e) => return e.into_response(),
    };
    match lookup_inner(reads, &body).await {
        Ok(response) => response,
        Err(e) => e.into_response(),
    }
}

async fn check_graph(reads: &Reads, expected: &str) -> Result<(), ApiError> {
    let current = reads.sources.current_dag().await?.ledger_digest();
    if expected != current {
        return Err(ApiError::Conflict(format!(
            "ledger graph mismatch (current {current}). Sync the deployed sources and recompute. Use --local for independent work."
        )));
    }
    Ok(())
}

async fn lookup_inner(reads: Reads, body: &[u8]) -> Result<Response, ApiError> {
    let request: LookupRequest = serde_json::from_slice(body).map_err(|e| {
        ApiError::BadRequest(format!(
            "the request body is not a ledger lookup: {e}\nSend JSON such as \
             {{\"hashes\": [{{\"node_id\": \"pipeline.py:report\", \"run_hash\": \"…\"}}]}}."
        ))
    })?;
    if !request.graph_digest.is_empty() {
        crate::guards::require_unmanaged()?;
        check_graph(&reads, &request.graph_digest).await?;
    }
    if request.hashes.is_empty() && request.nodes.is_empty() {
        let digest = if request.graph_digest.is_empty() {
            reads.sources.current_dag().await?.ledger_digest()
        } else {
            request.graph_digest
        };
        return Ok(Json(serde_json::json!({"results":[],"graph_digest":digest})).into_response());
    }
    let response = if reads.config.read_only {
        // A read-only server never opens the database itself.
        let snapshot = reads.snapshot_db().await?;
        let mut cfg = reads.config.resolved.clone();
        cfg.db_path = snapshot.path.clone();
        ledger::lookup(&cfg, &request).await?
    } else {
        ledger::lookup(&reads.config.resolved, &request).await?
    };
    Ok(Json(response).into_response())
}

/// `POST /ledger/runs` — record a run another machine computed, or one part of it
/// (`partial`): `201 {"run_id", "bytes_changed"}` once every object the request names is in
/// the store with its digest, or `409` with an envelope naming the node, and nothing of the
/// request recorded.
pub async fn post_run(
    State(reads): State<Reads>,
    State(lifecycle): State<Lifecycle>,
    body: Body,
) -> Response {
    let more = "Send the run's steps in several requests, each but the last with \
                \"partial\": true.";
    let body = match read(body, more) {
        Ok(body) => body,
        Err(e) => return e.into_response(),
    };
    match post_inner(reads, lifecycle, &body).await {
        Ok(response) => response,
        Err(e) => e.into_response(),
    }
}

async fn post_inner(reads: Reads, lifecycle: Lifecycle, body: &[u8]) -> Result<Response, ApiError> {
    // A draining server records no new runs (#190): the poster keeps the run and sends it
    // again with its next command, to the server that replaces this one.
    if lifecycle.is_draining() || lifecycle.shutdown.is_cancelled() {
        return Err(ApiError::Unavailable {
            message: "this server is shutting down and records no new runs\nThe run stays on \
                      the machine that posted it, and its next command against the server sends \
                      it again."
                .to_string(),
            retry_after: crate::guards::retry_after_secs(&reads.config),
        });
    }
    refuse_if_read_only(&reads.config)?;
    crate::guards::require_unmanaged()?;
    let post: LedgerPost = serde_json::from_slice(body).map_err(|e| {
        ApiError::BadRequest(format!(
            "the request body is not a ledger post: {e}\nSend {{\"run\": {{...}}, \"steps\": \
             [...]}} as `barca get` does after a run against this server."
        ))
    })?;
    check_graph(&reads, &post.run.graph_digest).await?;
    let cfg = &reads.config.resolved;
    let store = HelperStat {
        python: &reads.config.python,
        cfg,
    };
    let recheck = async {
        if reads.sources.current_dag().await?.ledger_digest() != post.run.graph_digest {
            return Err(Rejection::Conflict("ledger graph mismatch during verification. Sync the deployed sources and recompute.".into()));
        }
        Ok(())
    };
    match ledger::accept_checked(cfg, &store, &post, recheck).await {
        Ok(accepted) => Ok((StatusCode::CREATED, Json(accepted)).into_response()),
        Err(Rejection::Conflict(message)) => Err(ApiError::Conflict(message)),
        Err(Rejection::PartsMissing(message)) => Err(ApiError::ConflictBecause {
            message,
            reason: ledger::REASON_PARTS_MISSING,
        }),
        Err(Rejection::Usage(message)) => Err(ApiError::BadRequest(message)),
        Err(Rejection::Infra(e)) => Err(ApiError::Barca(e)),
    }
}

/// Invalidate the successes held for the step ids of a remote refresh before it can compute
/// new inputs. A refresh of more step ids than one body holds is sent in several requests
/// with the same `run_id`: each invalidates the ids it names (`accepted_at` is required in
/// each and not compared with anything, #1381).
pub async fn refresh(
    State(reads): State<Reads>,
    State(lifecycle): State<Lifecycle>,
    body: Body,
) -> Response {
    async {
        let body = read(
            body,
            "Name the step ids in several requests with the same run_id.",
        )?;
        refuse_if_read_only(&reads.config)?;
        crate::guards::require_unmanaged()?;
        if lifecycle.is_draining() || lifecycle.shutdown.is_cancelled() {
            return Err(ApiError::Unavailable {
                message: "this server is shutting down and accepts no new refresh invalidations"
                    .to_string(),
                retry_after: crate::guards::retry_after_secs(&reads.config),
            });
        }
        let request: ledger::RefreshRequest = serde_json::from_slice(&body)
            .map_err(|e| ApiError::BadRequest(format!("invalid ledger refresh: {e}")))?;
        check_graph(&reads, &request.graph_digest).await?;
        let accepted = ledger::invalidate_refresh(&reads.config.resolved, &request).await?;
        Ok::<_, ApiError>(Json(accepted).into_response())
    }
    .await
    .unwrap_or_else(IntoResponse::into_response)
}
