//! `barca gc`: evict cached results to keep `.barca/` under its size limit (RFC-0012).

use crate::error::{CliError, ErrorKind};
use barca_service::gc::GcOptions;

pub(crate) async fn gc_cmd(
    env: Option<&str>,
    max_size: Option<&str>,
    dry_run: bool,
    json: bool,
) -> Result<(), CliError> {
    let engine = |e: barca_service::BarcaError| CliError::from_barca(e, &Default::default());
    let max_size = max_size
        .map(barca_service::gc::size::parse)
        .transpose()
        .map_err(|e| CliError::from_prose(ErrorKind::Usage, format!("error: --max-size: {e}")))?;
    let cfg = barca_service::config::resolve(env).map_err(engine)?;
    // Ctrl-C stops the metadata pass between two batches (#750): what it cleared is kept,
    // and the command exits 130.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        for kind in [SignalKind::interrupt(), SignalKind::terminate()] {
            if let Ok(mut stream) = signal(kind) {
                let stop = stop.clone();
                tokio::spawn(async move {
                    if stream.recv().await.is_some() {
                        barca_service::errln!(
                            "[barca] gc: stopping at the next batch; what was cleared is kept"
                        );
                        stop.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                });
            }
        }
    }
    let opts = GcOptions {
        max_size,
        dry_run,
        env: env.map(String::from),
        progress: true,
        stop: Some(stop),
        metadata_tables: json,
    };
    let result = barca_service::gc::gc(&cfg, &opts).await.map_err(engine)?;
    crate::print::print_gc(&result, json);
    Ok(())
}
