//! Sql command implementation.

use std::path::PathBuf;

pub(crate) async fn sql_cmd(
    env: Option<&str>,
    query: &str,
    script: bool,
    files: Vec<PathBuf>,
    limit: Option<usize>,
    json: bool,
    python: &std::path::Path,
) -> Result<(), barca_service::BarcaError> {
    let cfg = barca_service::config::resolve(env)?;
    let file_args: Vec<String> = files.iter().map(|p| p.display().to_string()).collect();
    if script {
        let done = barca_service::sql::sql_script(&cfg, query, &file_args, python, limit).await?;
        // What ran is printed, then the statement that failed is the command's error.
        let (rendered, failed) = barca_service::report::render_sql_script(done, json);
        super::emit(rendered);
        return failed.map_or(Ok(()), Err);
    }
    let result = barca_service::sql::sql(&cfg, query, &file_args, python, limit).await?;
    super::emit(barca_service::report::render_sql(result, json));
    Ok(())
}
