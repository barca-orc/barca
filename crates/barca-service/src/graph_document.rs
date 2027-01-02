//! A graph document: its content rules, and local planning and execution (`barca graph`).

use crate::BarcaError;
use crate::commands::{FRONTEND, RunResult};
use crate::config::ResolvedConfig;
use crate::planner::ResourceConfig;
use crate::results::PlanResult;
use crate::selection::PartitionSelection;
use crate::submitted::{check_duckdb, python_content};
use barca_engine::interrupt::Interrupt;
use barca_model::dag::Dag;
pub use barca_model::graph_document::parse_document;
use std::path::Path;
use std::sync::Arc;

/// A validated graph with the separately requested targets and keys.
pub struct GraphRequest {
    dag: Arc<Dag>,
    targets: Vec<(String, String)>,
    partition: Option<PartitionSelection>,
}

impl GraphRequest {
    pub fn sql_only(&self) -> bool {
        self.dag
            .graph
            .node_weights()
            .all(|n| n.invoke.runtime == barca_engine::runtime::duckdb::RUNTIME)
    }
    pub fn parse(
        document: &str,
        targets: &[String],
        partition: Option<PartitionSelection>,
    ) -> Result<Self, BarcaError> {
        if targets.is_empty() {
            return Err(BarcaError::Usage("name at least one graph target".into()));
        }
        let mut dag = barca_model::graph_document::parse_json(document)
            .map_err(|e| BarcaError::Usage(format!("graph document: {e}")))?;
        for node in dag.graph.node_weights() {
            python_content(node)?;
            check_duckdb(&dag, node)?;
        }
        // Resolve a terminal publication to its input, preserving the producer's
        // cache identity. Only the selected destination is eligible, even on
        // upstream nodes. Run-wide redirection and suppression still apply.
        let publication = targets
            .iter()
            .find_map(|target| target.strip_prefix("sink="));
        let selected;
        let targets = if let Some(path) = publication {
            if targets.len() != 1 {
                return Err(BarcaError::Usage(
                    "request one sink target at a time".into(),
                ));
            }
            let mut inputs = dag.sink_nodes().filter(|s| s.destination.path == path);
            let sink = inputs
                .next()
                .ok_or_else(|| BarcaError::Usage(format!("no sink declares '{path}'")))?;
            if inputs.next().is_some() {
                return Err(BarcaError::Usage(format!(
                    "ambiguous sink destination '{path}'"
                )));
            }
            selected = [sink.input.to_owned()];
            drop(inputs);
            for node in dag.graph.node_weights_mut() {
                node.decl.sinks.retain(|sink| sink.path == path);
            }
            &selected[..]
        } else {
            targets
        };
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
