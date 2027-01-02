//! Operator handoff of a locally computed JSON result. Only a request made
//! through the owner-only socket of the active generation can reach the writer.
use crate::{error::ApiError, project_socket::ViaProjectSocket, read_cache::Reads};
use axum::{Extension, Json, extract::State};
use barca_service::helper_proc;
use serde_json::{Value, json};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Handoff {
    deployment: String,
    node_id: String,
    value: Value,
    imports: std::collections::BTreeMap<String, String>,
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
    if node.decl.kind != barca_service::NodeKind::Asset
        || !node.decl.partitions.is_empty()
        || node.decl.sinks.is_empty()
    {
        return Err(ApiError::BadRequest(
            "expected an unpartitioned asset with sinks".into(),
        ));
    }
    let pauses = barca_service::pauses::list(&cfg.db_path).await?;
    if pauses.iter().any(|p| {
        p.id == "*"
            || p.id == input.node_id
            || node
                .decl
                .sinks
                .iter()
                .any(|s| p.id.strip_prefix("sink=") == Some(&s.path))
    }) {
        return Err(ApiError::Conflict(
            "graph, target or destination paused".into(),
        ));
    }
    if !barca_service::db::begin_handoff(&cfg.db_path, &input.node_id, &input.imports).await? {
        return Err(ApiError::Conflict(
            "upstream input changed. Pull and recompute".into(),
        ));
    }
    let io = |e| ApiError::Barca(barca_service::BarcaError::Io(e));
    let temp = tempfile::Builder::new()
        .suffix(".json")
        .tempfile()
        .map_err(io)?;
    serde_json::to_writer(temp.as_file(), &input.value).map_err(|e| io(e.into()))?;
    let mut cmd = helper_proc::python_module(
        &reads.config.python,
        "barca._sinks",
        cfg.storage_options_json.as_deref(),
    );
    cmd.arg("republish").kill_on_drop(true);
    let item = json!({
        "node_id":input.node_id,
        "path":temp.path(),
        "format":"json",
        "sinks":node.decl.sinks
    });
    let result = helper_proc::run_json::<Value>(cmd, &json!({"items":[item]}), None)
        .await
        .map_err(|_| ApiError::NoHelper("publication helper failed".into()))?;
    let answers = result["items"][0]["sinks"]
        .as_array()
        .ok_or_else(|| ApiError::NoHelper("missing publication results".into()))?;
    if answers.len() != node.decl.sinks.len() || answers.iter().any(|a| a.get("error").is_some()) {
        return Err(ApiError::NoHelper(
            "one or more destinations failed to publish".into(),
        ));
    }
    Ok(Json(
        json!({"node_id":input.node_id,"published":answers.len()}),
    ))
}
