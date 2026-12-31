//! Submitted graphs: `POST /dynamic` puts one in force, `GET /dynamic/{revision}` returns the
//! exact UTF-8 document received. A revision addresses those bytes.
use crate::error::ApiError;
use crate::guards::{refuse_if_draining, refuse_if_read_only};
use crate::read_cache::Reads;
use crate::state::AppState;
use axum::Json;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use barca_service::BarcaError;
use serde::Serialize;
use std::io::ErrorKind;
use std::sync::atomic::Ordering;

#[derive(Serialize)]
pub(crate) struct Receipt {
    graph_id: String,
    revision: String,
    nodes: usize,
}

pub(crate) async fn submit(
    State(state): State<AppState>,
    body: String,
) -> Result<(StatusCode, Json<Receipt>), ApiError> {
    refuse_if_read_only(&state.reads.config)?;
    crate::guards::require_unmanaged()?;
    refuse_if_draining(&state.lifecycle, &state.reads.config)?;
    let sources = &state.reads.sources;
    let one_at_a_time = sources.submitting.lock().await;
    let receipt = barca_service::submitted::activate(
        &state.config.resolved,
        &state.config.files,
        &state.config.python,
        body,
    )
    .await
    .map_err(|err| match err {
        BarcaError::Usage(why) => ApiError::BadRequest(why),
        other => other.into(),
    })?;
    sources.generation.fetch_add(1, Ordering::Relaxed);
    drop(one_at_a_time);
    // So that `GET /health` and the scheduler see it before anything else asks.
    state.reads.loaded_dag().await?;
    let status = if receipt.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(Receipt {
            graph_id: receipt.graph_id,
            revision: receipt.revision,
            nodes: receipt.nodes,
        }),
    ))
}

pub(crate) async fn document(
    State(reads): State<Reads>,
    Path(revision): Path<String>,
) -> Result<impl axum::response::IntoResponse, ApiError> {
    if revision.len() != 64
        || !revision
            .bytes()
            .all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(ApiError::BadRequest(
            "expected a lowercase SHA-256 revision".into(),
        ));
    }
    let body = tokio::fs::read(
        barca_service::submitted::documents_dir(&reads.config.resolved).join(&revision),
    )
    .await
    .map_err(|err| {
        if err.kind() == ErrorKind::NotFound {
            ApiError::NotFound(format!("unknown graph revision {revision}"))
        } else {
            BarcaError::Io(err).into()
        }
    })?;
    Ok(([(header::CONTENT_TYPE, "application/json")], body))
}
