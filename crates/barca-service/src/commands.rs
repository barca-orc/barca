//! The get and run entry points (`barca-run`'s `commands`) as the hosts call them. A run asks
//! three things of the Python frontend, each when it needs it: the graph of the files it was
//! given, the `Manual` nodes the cache size limit keeps, and the `batches_by` labels of the
//! keys that run. `barca-run` takes a graph and does not read Python, so each entry point here
//! hands it the frontend's functions ([`FRONTEND`]). The rest is `barca_run::commands` as it is.

pub use barca_run::commands::{RunResult, ServedRun, find_python, upload_pending_now};

use crate::BarcaError;
use crate::cache::CachePolicy;
use crate::results::{GetResult, MultiResult};
use barca_run::execution::Frontend;
use tokio::sync::mpsc::UnboundedSender;

/// The Python frontend as a run uses it ([`barca_run::execution::Frontend`]).
pub(crate) const FRONTEND: Frontend = Frontend {
    load: barca_python::load::build_dag_blocking_until,
    manual_nodes: barca_python::manual::manual_nodes,
    labels: barca_python::batch_spec::evaluate_labels_blocking,
};

/// [`barca_run::commands::get`].
pub async fn get(
    cfg: &barca_model::config::ResolvedConfig,
    target_name: Option<&str>,
    file_args: &[String],
    python: &std::path::Path,
    policy: CachePolicy,
    agent_mode: bool,
    cancel: impl Into<barca_engine::interrupt::Interrupt>,
) -> Result<GetResult, BarcaError> {
    barca_run::commands::get(
        FRONTEND,
        cfg,
        target_name,
        file_args,
        python,
        policy,
        agent_mode,
        cancel,
    )
    .await
}

/// [`barca_run::commands::run`].
pub async fn run(
    cfg: &barca_model::config::ResolvedConfig,
    target_name: &str,
    file_args: &[String],
    python: &std::path::Path,
    policy: CachePolicy,
    agent_mode: bool,
    cancel: impl Into<barca_engine::interrupt::Interrupt>,
) -> Result<GetResult, BarcaError> {
    barca_run::commands::run(
        FRONTEND,
        cfg,
        target_name,
        file_args,
        python,
        policy,
        agent_mode,
        cancel,
    )
    .await
}

/// [`barca_run::commands::get_streaming`].
#[allow(clippy::too_many_arguments)]
pub async fn get_streaming(
    cfg: &barca_model::config::ResolvedConfig,
    target_name: Option<&str>,
    file_args: &[String],
    python: &std::path::Path,
    policy: CachePolicy,
    agent_mode: bool,
    cancel: impl Into<barca_engine::interrupt::Interrupt>,
    event_tx: Option<UnboundedSender<barca_model::RunEvent>>,
    partition: Option<barca_compile::selection::PartitionSelection>,
    batch: barca_engine::batch::BatchOverride,
) -> Result<GetResult, BarcaError> {
    barca_run::commands::get_streaming(
        FRONTEND,
        cfg,
        target_name,
        file_args,
        python,
        policy,
        agent_mode,
        cancel,
        event_tx,
        partition,
        batch,
    )
    .await
}

/// [`barca_run::commands::run_streaming`].
#[allow(clippy::too_many_arguments)]
pub async fn run_streaming(
    cfg: &barca_model::config::ResolvedConfig,
    target_name: &str,
    file_args: &[String],
    python: &std::path::Path,
    policy: CachePolicy,
    agent_mode: bool,
    cancel: impl Into<barca_engine::interrupt::Interrupt>,
    event_tx: Option<UnboundedSender<barca_model::RunEvent>>,
    partition: Option<barca_compile::selection::PartitionSelection>,
    batch: barca_engine::batch::BatchOverride,
) -> Result<GetResult, BarcaError> {
    barca_run::commands::run_streaming(
        FRONTEND,
        cfg,
        target_name,
        file_args,
        python,
        policy,
        agent_mode,
        cancel,
        event_tx,
        partition,
        batch,
    )
    .await
}

/// [`barca_run::commands::get_many_streaming`].
#[allow(clippy::too_many_arguments)]
pub async fn get_many_streaming(
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    file_args: &[String],
    python: &std::path::Path,
    policy: CachePolicy,
    agent_mode: bool,
    cancel: impl Into<barca_engine::interrupt::Interrupt>,
    event_tx: Option<UnboundedSender<barca_model::RunEvent>>,
    partition: Option<barca_compile::selection::PartitionSelection>,
    batch: barca_engine::batch::BatchOverride,
) -> Result<MultiResult, BarcaError> {
    barca_run::commands::get_many_streaming(
        FRONTEND,
        cfg,
        target_names,
        file_args,
        python,
        policy,
        agent_mode,
        cancel,
        event_tx,
        partition,
        batch,
    )
    .await
}

/// [`barca_run::commands::run_many_streaming`].
#[allow(clippy::too_many_arguments)]
pub async fn run_many_streaming(
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    file_args: &[String],
    python: &std::path::Path,
    policy: CachePolicy,
    agent_mode: bool,
    cancel: impl Into<barca_engine::interrupt::Interrupt>,
    event_tx: Option<UnboundedSender<barca_model::RunEvent>>,
    partition: Option<barca_compile::selection::PartitionSelection>,
    batch: barca_engine::batch::BatchOverride,
) -> Result<MultiResult, BarcaError> {
    barca_run::commands::run_many_streaming(
        FRONTEND,
        cfg,
        target_names,
        file_args,
        python,
        policy,
        agent_mode,
        cancel,
        event_tx,
        partition,
        batch,
    )
    .await
}

/// [`barca_run::commands::serve_run`].
pub async fn serve_run(run: ServedRun<'_>) -> Result<RunResult, BarcaError> {
    barca_run::commands::serve_run(FRONTEND, run).await
}
