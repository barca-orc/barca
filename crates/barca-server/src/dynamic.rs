//! Immutable submissions. A revision addresses the exact UTF-8 document received.
use crate::error::ApiError;
use crate::guards::{refuse_if_draining, refuse_if_read_only};
use crate::read_cache::Reads;
use crate::state::AppState;
use axum::Json;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use barca_service::BarcaError;
use serde::Serialize;
use std::io::{ErrorKind, Write};
use std::path::PathBuf;

#[derive(Serialize)]
pub(crate) struct Receipt {
    graph_id: String,
    revision: String,
    nodes: usize,
}

fn directory(reads: &Reads) -> PathBuf {
    reads.config.resolved.project_root.join(".barca/dynamic")
}

fn store(dir: PathBuf, body: String) -> Result<(StatusCode, Json<Receipt>), ApiError> {
    let parsed = barca_service::graph_document::parse_document(&body)
        .map_err(|err| ApiError::BadRequest(err.to_string()))?;
    let revision = barca_service::hash::sha256_hex(body.as_bytes());
    std::fs::create_dir_all(&dir).map_err(BarcaError::Io)?;
    let mut tmp = tempfile::NamedTempFile::new_in(&dir).map_err(BarcaError::Io)?;
    tmp.write_all(body.as_bytes()).map_err(BarcaError::Io)?;
    tmp.as_file().sync_all().map_err(BarcaError::Io)?;
    let status = match tmp.persist_noclobber(dir.join(&revision)) {
        Ok(_) => StatusCode::CREATED,
        Err(err) if err.error.kind() == ErrorKind::AlreadyExists => StatusCode::OK,
        Err(err) => return Err(BarcaError::Io(err.error).into()),
    };
    Ok((
        status,
        Json(Receipt {
            graph_id: parsed.graph_id,
            revision,
            nodes: parsed.dag.graph.node_count(),
        }),
    ))
}

pub(crate) async fn submit(
    State(state): State<AppState>,
    body: String,
) -> Result<(StatusCode, Json<Receipt>), ApiError> {
    refuse_if_read_only(&state.reads.config)?;
    refuse_if_draining(&state.lifecycle, &state.reads.config)?;
    let dir = directory(&state.reads);
    tokio::task::spawn_blocking(move || store(dir, body))
        .await
        .map_err(|err| BarcaError::Io(std::io::Error::other(err)))?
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
    let body = tokio::fs::read(directory(&reads).join(&revision))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn revisions_are_immutable_and_retries_are_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_owned();
        let doc = r#"{"schema_version":1,"graph_id":"../billing","nodes":[]}"#;
        assert!(store(path.clone(), "{}".into()).is_err());
        let (status, Json(first)) = store(path.clone(), doc.into()).unwrap();
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(store(path.clone(), doc.into()).unwrap().0, StatusCode::OK);
        let (_, Json(second)) = store(path.clone(), format!("{doc}\n")).unwrap();
        assert_ne!(first.revision, second.revision);
        assert_eq!(
            std::fs::read_to_string(path.join(first.revision)).unwrap(),
            doc
        );
    }
}
