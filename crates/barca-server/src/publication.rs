//! Operators hand off artifacts through the active generation's private socket.
//! Only the deployed graph supplies destinations and artifact readers.
use crate::{error::ApiError, project_socket::ViaProjectSocket, read_cache::Reads};
use axum::{Extension, Json, extract::State};
use barca_service::{StepId, helper_proc, model::PartitionSpec};
use base64::prelude::*;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Handoff {
    deployment: String,
    node_id: String,
    // A legacy JSON value may itself be null. Distinguish it from an absent field.
    #[serde(default, deserialize_with = "present")]
    value: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    artifacts: Option<Vec<Artifact>>,
    imports: BTreeMap<String, String>,
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Artifact {
    #[serde(deserialize_with = "Deserialize::deserialize")]
    key: Option<String>,
    format: String,
    data: String,
    sha256: String,
}

struct Decoded {
    key: Option<String>,
    format: String,
    bytes: Vec<u8>,
}

impl Artifact {
    fn decode(self) -> Result<Decoded, ApiError> {
        if !matches!(self.format.as_str(), "json" | "parquet" | "csv" | "pickle") {
            return Err(ApiError::BadRequest("unsupported artifact format".into()));
        }
        let bytes = BASE64_STANDARD
            .decode(self.data)
            .map_err(|_| ApiError::BadRequest("invalid artifact encoding".into()))?;
        if barca_service::hash::sha256_hex(&bytes) != self.sha256 {
            return Err(ApiError::BadRequest("artifact digest mismatch".into()));
        }
        if self.format == "json" {
            serde_json::from_slice::<Value>(&bytes)
                .map_err(|_| ApiError::BadRequest("invalid JSON artifact".into()))?;
        }
        Ok(Decoded {
            key: self.key,
            format: self.format,
            bytes,
        })
    }
}

pub(crate) async fn publish(
    State(reads): State<Reads>,
    socket: Option<Extension<ViaProjectSocket>>,
    Json(input): Json<Handoff>,
) -> Result<Json<Value>, ApiError> {
    if socket.is_none() {
        return Err(ApiError::Forbidden(
            "publication requires the deployment host's project socket".into(),
        ));
    }
    crate::guards::refuse_if_read_only(&reads.config)?;
    if std::env::var("BARCA_DEPLOYMENT").ok().as_ref() != Some(&input.deployment) {
        return Err(ApiError::Conflict(
            "deployment changed. Pull and recompute".into(),
        ));
    }
    let cfg = &reads.config.resolved;
    if !cfg.sinks.is_declared() {
        return Err(ApiError::Conflict(
            "publication requires declared sinks".into(),
        ));
    }
    let dag = reads.sources.current_dag().await?;
    let node = dag
        .get_node(&input.node_id)
        .ok_or_else(|| ApiError::BadRequest("unknown deployment asset".into()))?;
    let decl = &node.decl;
    if decl.kind != barca_service::NodeKind::Asset || decl.sinks.is_empty() {
        return Err(ApiError::BadRequest("expected an asset with sinks".into()));
    }
    let artifacts = match (input.value, input.artifacts) {
        (Some(value), None) => {
            let bytes =
                serde_json::to_vec(&value).map_err(|e| ApiError::BadRequest(e.to_string()))?;
            vec![Decoded {
                key: None,
                format: "json".into(),
                bytes,
            }]
        }
        (None, Some(items)) if !items.is_empty() => items
            .into_iter()
            .map(Artifact::decode)
            .collect::<Result<Vec<_>, _>>()?,
        _ => {
            return Err(ApiError::BadRequest(
                "expected a value or a nonempty artifact list".into(),
            ));
        }
    };
    let io = |e| ApiError::Barca(barca_service::BarcaError::Io(e));
    let stage = tempfile::tempdir().map_err(io)?;
    let mut ids = HashSet::new();
    let has_files = decl.sinks.iter().any(|sink| !sink.is_dataset());
    let mut filenames = HashSet::new();
    let mut items = Vec::new();
    for (index, artifact) in artifacts.into_iter().enumerate() {
        let id = artifact.key.as_ref().map_or_else(
            || input.node_id.clone(),
            |key| format!("{}[{key}]", input.node_id),
        );
        let step = StepId::parse(&id);
        let key = &step.partition;
        if step.base_id() != input.node_id
            || step.display() != id
            || !ids.insert(id.clone())
            || key.len() != decl.partitions.len()
            || !decl.partitions.iter().all(|(dim, spec)| {
                key.get(dim).is_some_and(|v| match spec {
                    PartitionSpec::Static { values } => values.iter().any(|k| k.text() == *v),
                    _ => true,
                })
            })
        {
            return Err(ApiError::BadRequest(format!(
                "invalid or duplicate deployment key: {id}"
            )));
        }
        // File sinks sanitize key suffixes. Distinct keys can map to one file.
        if has_files && !filenames.insert(barca_service::safe_node_id(&id)) {
            return Err(ApiError::BadRequest(format!(
                "conflicting file destination for {id}"
            )));
        }
        let format = artifact.format;
        let path = stage.path().join(format!("{index}.{format}"));
        tokio::fs::write(&path, artifact.bytes).await.map_err(io)?;
        items.push(json!({
            "node_id": id,
            "partition": key.to_map(),
            "path": path,
            "format": format,
            "frame_type": barca_service::python_return_type(&node.invoke),
            "copy_only": format == "pickle",
            "sinks": decl.sinks
        }));
    }
    let pauses = barca_service::pauses::list(&cfg.db_path).await?;
    if pauses.iter().any(|p| {
        p.id == "*"
            || p.id == input.node_id
            || ids.contains(&p.id)
            || decl
                .sinks
                .iter()
                .any(|s| p.id.strip_prefix("sink=") == Some(&s.path))
    }) {
        return Err(ApiError::Conflict(
            "graph, target or destination paused".into(),
        ));
    }
    let ids: Vec<_> = ids.into_iter().collect();
    if !barca_service::db::begin_handoff(&cfg.db_path, &ids, &input.imports).await? {
        return Err(ApiError::Conflict(
            "upstream input changed. Pull and recompute".into(),
        ));
    }
    let mut cmd = helper_proc::python_module(
        &reads.config.python,
        "barca._sinks",
        cfg.storage_options_json.as_deref(),
    );
    cmd.arg("republish").kill_on_drop(true);
    let result = helper_proc::run_json::<Value>(cmd, &json!({"items":items}), None)
        .await
        .map_err(|_| ApiError::NoHelper("publication helper failed".into()))?;
    let answers = result["items"]
        .as_array()
        .ok_or_else(|| ApiError::NoHelper("missing publication results".into()))?;
    if answers.len() != ids.len()
        || answers.iter().any(|item| {
            item["sinks"].as_array().is_none_or(|a| {
                a.len() != decl.sinks.len() || a.iter().any(|s| s.get("error").is_some())
            })
        })
    {
        return Err(ApiError::NoHelper(
            "one or more destinations failed to publish".into(),
        ));
    }
    Ok(Json(
        json!({"node_id":input.node_id,"published":ids.len()*decl.sinks.len()}),
    ))
}
