//! Read a graph from a local file or stdin and pass its text to the same service entry point.

use crate::args::OutputMode;
use crate::request::GraphRequest;
use barca_service::BarcaError;
use barca_service::commands::RunResult;
use std::io::Read;
use std::path::Path;

pub(crate) async fn perform(request: GraphRequest, python: &Path) -> Result<(), BarcaError> {
    let (text, source) = if request.source == Path::new("-") {
        let mut text = String::new();
        (
            std::io::stdin()
                .lock()
                .read_to_string(&mut text)
                .map(|_| text),
            "stdin".into(),
        )
    } else {
        (
            std::fs::read_to_string(&request.source),
            request.source.display().to_string(),
        )
    };
    let text = text
        .map_err(|e| BarcaError::Usage(format!("cannot read graph document from {source}: {e}")))?;
    let graph = barca_service::graph_document::GraphRequest::parse(
        &text,
        &request.targets,
        request.partition,
    )?;
    let cfg = barca_service::config::resolve(None)?;
    if request.plan {
        let result = graph.plan(&cfg)?;
        super::emit(barca_service::report::render_plan(&result));
        return Ok(());
    }
    let mode = OutputMode::Json;
    match graph
        .run(&cfg, python, super::execute::cancel_on_ctrl_c())
        .await
        .inspect_err(|e| super::execute::print_failed_run(e, mode))?
    {
        RunResult::Multi(result) => {
            super::execute::print_multi(&result, mode, "ran", None, &cfg, python).await
        }
        RunResult::Single(result) => {
            let output = barca_service::values::task_output(
                python,
                &cfg,
                result.final_output.as_ref(),
                result.partitions.as_deref(),
                result.key_summary.as_ref(),
            )
            .await;
            super::emit(barca_service::report::render_run(
                &result,
                &request.targets[0],
                output,
                mode.into(),
                None,
            ));
            Ok(())
        }
    }
}
