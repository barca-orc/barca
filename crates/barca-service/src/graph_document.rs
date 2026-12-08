//! Local planning and execution for a submitted graph definition.

use crate::BarcaError;
use crate::commands::{FRONTEND, RunResult};
use crate::config::ResolvedConfig;
use crate::planner::ResourceConfig;
use crate::results::PlanResult;
use crate::selection::PartitionSelection;
use barca_engine::interrupt::Interrupt;
use barca_model::dag::Dag;
pub use barca_model::graph_document::parse_document;
use barca_model::ir::DagNode;
use serde::Deserialize;
use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

/// A validated graph with the separately requested targets and keys.
pub struct GraphRequest {
    dag: Arc<Dag>,
    targets: Vec<(String, String)>,
    partition: Option<PartitionSelection>,
}

impl GraphRequest {
    pub fn parse(
        document: &str,
        targets: &[String],
        partition: Option<PartitionSelection>,
    ) -> Result<Self, BarcaError> {
        if targets.is_empty() {
            return Err(BarcaError::Usage("name at least one graph target".into()));
        }
        let dag = barca_model::graph_document::parse_json(document)
            .map_err(|e| BarcaError::Usage(format!("graph document: {e}")))?;
        for node in dag.graph.node_weights() {
            validate_python_content(node)?;
        }
        let targets = crate::targets::resolve_targets(&dag, targets, "").map_err(|error| {
            BarcaError::Usage(format!(
                "graph target: {error}\nChoose a node ID from the graph document."
            ))
        })?;
        Ok(Self {
            dag: Arc::new(dag),
            targets,
            partition,
        })
    }

    pub fn plan(&self, cfg: &ResolvedConfig) -> Result<PlanResult, BarcaError> {
        let sizing = crate::sizing::sizing_for(cfg, None);
        let resources = ResourceConfig {
            pool_size: sizing.pool_size,
            concurrency_groups: Default::default(),
        };
        let ids: Vec<&str> = self.targets.iter().map(|(_, id)| id.as_str()).collect();
        let partition = self.partition.as_ref();
        let mut plan =
            crate::targets::plan_for_targets(&self.dag, &ids, &resources, "graph", partition);
        let selection = crate::queries::narrow_plan(&self.dag, partition, &ids, &mut plan)?;
        barca_run::execution::refuse_other_runtimes(&plan)?;
        Ok(crate::queries::render_plan(
            &self.dag, sizing, &plan, selection,
        ))
    }

    pub async fn run(
        self,
        cfg: &ResolvedConfig,
        python: &Path,
        interrupt: Interrupt,
    ) -> Result<RunResult, BarcaError> {
        let targets: Vec<String> = self.targets.into_iter().map(|(name, _)| name).collect();
        crate::pauses::check_request(&cfg.db_path, &targets).await?;
        let frontend = barca_run::execution::Frontend {
            // Python discovery cannot tell which submitted definitions are Manual.
            manual_nodes: |_, _| None,
            ..FRONTEND
        };
        barca_run::commands::run_graph(
            frontend,
            self.dag,
            cfg,
            &targets,
            python,
            self.partition,
            interrupt,
        )
        .await
    }
}

/// Validate the Python runtime's content before sending it to a worker. The graph model
/// carries runtime payloads as opaque JSON.
fn validate_python_content(node: &DagNode) -> Result<(), BarcaError> {
    if node.invoke.runtime != barca_model::python_content::RUNTIME {
        return Ok(());
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Content {
        source_file: PathBuf,
        function_name: String,
        #[serde(default)]
        param_types: HashMap<String, String>,
        return_type: Option<String>,
    }
    let invalid =
        |detail| BarcaError::Usage(format!("graph node '{}', content: {detail}", node.id));
    let Content {
        source_file,
        function_name,
        param_types,
        return_type,
    } = serde_json::from_value(node.invoke.content.clone()).map_err(|e| invalid(e.to_string()))?;
    if source_file.extension().is_none_or(|ext| ext != "py")
        || source_file
            .components()
            .any(|c| !matches!(c, Component::CurDir | Component::Normal(_)))
    {
        return Err(invalid(
            "source_file must be a project-relative .py path".into(),
        ));
    }
    if function_name.trim().is_empty() {
        return Err(invalid("function_name must name a Python function".into()));
    }
    use barca_model::model::ValueType::*;
    let types = [Pandas, Polars, PolarsLazy, PyArrow, PyArrowDataset, DuckDB].map(|t| t.as_str());
    let check_type = |field: &str, value: &str| {
        if types.contains(&value) {
            Ok(())
        } else {
            Err(invalid(format!(
                "{field} has unsupported frame type '{value}'"
            )))
        }
    };
    for (name, frame_type) in param_types {
        check_type(&format!("param_types.{name}"), &frame_type)?;
    }
    if let Some(frame_type) = return_type {
        check_type("return_type", &frame_type)?;
    }
    Ok(())
}
