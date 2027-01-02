//! Local graph documents can run trusted SQL in a separate DuckDB process per call.
//! Workers are slots. No interpreter or database is shared between calls.
use super::*;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;

pub mod dataset;
pub const RUNTIME: &str = "duckdb";

pub struct Pool {
    events: Events,
    root: PathBuf,
    staging: PathBuf,
    upload: Option<PathBuf>,
    next: usize,
    ready: Vec<WorkerId>,
    tasks: HashMap<usize, JoinHandle<()>>,
}

impl Pool {
    pub fn new(events: Events, root: PathBuf, staging: PathBuf, upload: Option<PathBuf>) -> Self {
        Self {
            events,
            root,
            staging,
            upload,
            next: 0,
            ready: vec![],
            tasks: HashMap::new(),
        }
    }
}

fn literal(path: &str) -> String {
    format!("'{}'", path.replace('\'', "''"))
}

/// Match the partition suffix used by the Python publisher.
pub fn destination(path: &str, step: &str) -> String {
    let Some(start) = step.find('[') else {
        return path.into();
    };
    let part = barca_model::safe_node_id(&step[start..]);
    let suffix = std::path::Path::new(path)
        .extension()
        .map_or(0, |s| s.len() + 1);
    let (stem, ext) = path.split_at(path.len() - suffix);
    format!("{stem}{part}{ext}")
}

struct Query {
    sql: String,
    path: PathBuf,
    timeout: u32,
    sinks: Vec<barca_model::SinkDecl>,
    step: String,
    staging: PathBuf,
    upload: Option<PathBuf>,
}

impl Query {
    fn prepare(pool: &Pool, work: Work<'_>) -> Result<Self, String> {
        let mut sql = String::new();
        // Use SQL variables so keys are always values, never SQL fragments.
        for (dim, value) in work.step.partition.iter() {
            sql.push_str(&format!(
                "SET VARIABLE \"barca_{}\" = {};\n",
                dim.replace('"', "\"\""),
                literal(value)
            ));
        }
        for (name, input) in work.inputs {
            let paths = match input {
                Input::Artifact(path) => literal(path),
                Input::Collected(parts) if !parts.is_empty() => format!(
                    "[{}]",
                    parts
                        .iter()
                        .map(|p| literal(&p.path))
                        .collect::<Vec<_>>()
                        .join(",")
                ),
                Input::Collected(_) => {
                    return Err("an empty Parquet collection has no schema".into());
                }
                Input::Keyed { .. } => return Err("DuckDB needs Parquet inputs".into()),
            };
            let view = name.replace('"', "\"\"");
            sql.push_str(&format!("CREATE OR REPLACE TEMP VIEW \"{view}\" AS SELECT * FROM read_parquet({paths}, hive_partitioning=false);\n"));
        }
        let query = work.invoke.content["sql"]
            .as_str()
            .ok_or("missing DuckDB sql")?;
        let query = query.trim().trim_end_matches(';');
        if let Some(columns) = work.sort_by.filter(|cols| !cols.is_empty()) {
            let order = columns
                .iter()
                .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(",");
            sql.push_str(&format!(
                "COPY (SELECT * FROM (\n{query}\n) ORDER BY {order})"
            ));
        } else {
            sql.push_str(&format!("COPY (\n{query}\n)"));
        }
        let relative = barca_model::artifact_rel_path(
            &work.step.base,
            work.run_hash.ok_or("missing run hash")?,
            ".parquet",
        );
        Ok(Self {
            sql,
            path: pool.root.join(relative),
            step: work.step.display(),
            sinks: work.sinks.to_vec(),
            staging: pool.staging.clone(),
            upload: pool.upload.clone(),
            timeout: work.timeout_seconds,
        })
    }

    fn stage(&self, statement: &mut String) -> Result<tempfile::TempPath, String> {
        let dir = self.path.parent().unwrap();
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        let temp = tempfile::NamedTempFile::new_in(dir).map_err(|e| e.to_string())?;
        statement.push_str(&format!(
            "{} TO {} (FORMAT PARQUET);\n",
            self.sql,
            literal(&temp.path().to_string_lossy())
        ));
        Ok(temp.into_temp_path())
    }

    async fn run(statement: String, timeout: u32) -> Result<(), String> {
        // Feed the script on stdin. A batch can exceed the platform's argv limit.
        use std::io::{Seek, Write};
        let mut script = tempfile::tempfile().map_err(|e| e.to_string())?;
        script
            .write_all(statement.as_bytes())
            .and_then(|_| script.rewind())
            .map_err(|e| e.to_string())?;
        let mut command = tokio::process::Command::new("duckdb");
        command
            .kill_on_drop(true)
            .args(["-batch", "-bail", "-init", "/dev/null"]);
        use std::process::Stdio;
        command
            .env_remove("BARCA_SERVER_TOKEN")
            .stdin(Stdio::from(script))
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        barca_proc::helper_proc::shield_from_ctrl_c(&mut command);
        let child = barca_proc::helper_proc::spawn(&mut command)
            .map_err(|e| format!("cannot start duckdb on PATH: {e}"))?;
        let output = if timeout == 0 {
            child.wait_with_output().await
        } else {
            tokio::time::timeout(
                Duration::from_secs(timeout.into()),
                child.wait_with_output(),
            )
            .await
            .map_err(|_| format!("DuckDB query timed out after {}s", timeout))?
        }
        .map_err(|e| format!("waiting for DuckDB: {e}"))?;
        if !output.status.success() {
            return Err(format!(
                "DuckDB {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        Ok(())
    }

    async fn commit(self, temp: tempfile::TempPath, start: Instant) -> Result<ArtifactRef, String> {
        let size_bytes = std::fs::metadata(&temp).map_err(|e| e.to_string())?.len();
        if size_bytes == 0 {
            return Err("DuckDB produced no Parquet artifact".into());
        }
        tokio::task::spawn_blocking(move || self.finish(temp, size_bytes, start))
            .await
            .map_err(|e| e.to_string())?
    }

    fn finish(
        self,
        temp: tempfile::TempPath,
        size_bytes: u64,
        start: Instant,
    ) -> Result<ArtifactRef, String> {
        use sha2::{Digest, Sha256};
        let mut sha = Sha256::new();
        use std::io::Read;
        let mut file = std::fs::File::open(&temp).map_err(|e| e.to_string())?;
        let mut buf = [0; 65536];
        loop {
            let n = file.read(&mut buf).map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }
            sha.update(&buf[..n]);
        }
        let content_hash = Some(barca_model::hash::hex(&sha.finalize()));
        let pin = |dir: &std::path::Path, prefix: &std::ffi::OsStr| -> std::io::Result<String> {
            std::fs::create_dir_all(dir)?;
            let file = tempfile::Builder::new().prefix(prefix).tempfile_in(dir)?;
            std::fs::copy(&temp, file.path())?;
            Ok(file.into_temp_path().keep()?.to_string_lossy().into_owned())
        };
        let upload_snapshot = self
            .upload
            .as_ref()
            .map(|p| pin(p.parent().unwrap(), p.file_name().unwrap()))
            .transpose()
            .map_err(|e| e.to_string())?;
        let mut sinks = Vec::new();
        for sink in self.sinks {
            let staged = pin(&self.staging, "duckdb-".as_ref()).map_err(|e| e.to_string())?;
            let path = if sink.is_dataset() {
                sink.path.clone()
            } else {
                destination(&sink.path, &self.step)
            };
            let payload = if sink.is_dataset() {
                let step = barca_model::StepId::parse(&self.step);
                serde_json::json!({
                    "kind":"duckdb_dataset",
                    "staged":staged,
                    "declaration":sink,
                    "partition":step.partition.to_map(),
                    "asset":step.base_id()
                })
            } else {
                serde_json::json!({"kind":"file","staged":staged})
            };
            sinks.push(barca_proc::protocol::SinkOutcome {
                path,
                status: "prepared".into(),
                sink: Some(sink.path),
                publish: Some(payload),
                size_bytes: Some(size_bytes),
                error: None,
                files: None,
                warning: None,
                seconds: None,
                redirected_from: sink.declared.map(String::from),
            });
        }
        temp.persist(&self.path).map_err(|e| e.to_string())?;
        Ok(ArtifactRef {
            // The transfer layout maps canonical mirror paths to store keys.
            path: self
                .path
                .canonicalize()
                .map_err(|e| e.to_string())?
                .to_string_lossy()
                .into_owned(),
            format: "parquet".into(),
            content_hash,
            upload_snapshot,
            sinks,
            size_bytes,
            elapsed_seconds: Some(start.elapsed().as_secs_f64()),
            ..Default::default()
        })
    }
}

impl Runtime for Pool {
    fn start_workers(&mut self, n: usize) -> usize {
        self.ready.extend((self.next..self.next + n).map(WorkerId));
        self.next += n;
        let events = self.events.clone();
        tokio::spawn(async move {
            events.send(Event::Poll).await;
        });
        n
    }
    fn starting(&self) -> usize {
        self.ready.len()
    }
    fn poll(&mut self) -> Vec<WorkerId> {
        std::mem::take(&mut self.ready)
    }
    fn dispatch(&mut self, worker: WorkerId, batch: Batch<'_>) -> bool {
        let call = batch.call;
        let jobs: Vec<_> = batch
            .work
            .into_iter()
            .map(|mut work| {
                if let Some(call) = call {
                    work.sort_by = call.sort_by;
                }
                (work.step.display(), Query::prepare(self, work))
            })
            .collect();
        let batched = call.is_some();
        let events = self.events.clone();
        self.tasks.insert(
            worker.0,
            tokio::spawn(async move {
                // A scheduler lease can include unrelated calls. Only a declared
                // batch shares a process, timeout and failure across its keys.
                let width = if batched { jobs.len().max(1) } else { 1 };
                let mut jobs = jobs.into_iter().peekable();
                while jobs.peek().is_some() {
                    let start = Instant::now();
                    let mut script = format!("SET VARIABLE barca_batch_size = {width};\n");
                    let mut timeout = 0;
                    let staged: Vec<_> = jobs
                        .by_ref()
                        .take(width)
                        .map(|(step, job)| {
                            let item = job.and_then(|q| {
                                timeout = q.timeout;
                                let tmp = q.stage(&mut script)?;
                                Ok((q, tmp))
                            });
                            (step, item)
                        })
                        .collect();
                    let ran = Query::run(script, timeout).await;
                    for (step, job) in staged {
                        let result = match (job, &ran) {
                            (Ok((query, tmp)), Ok(())) => query.commit(tmp, start).await,
                            (Err(e), _) => Err(e),
                            (_, Err(e)) => Err(e.clone()),
                        };
                        let event = match result {
                            Ok(artifact) => Event::Completed {
                                worker,
                                step,
                                artifact: Box::new(artifact),
                            },
                            Err(error) => Event::Failed {
                                worker,
                                step,
                                failure: Box::new(Failure {
                                    error,
                                    log: None,
                                    elapsed: start.elapsed().as_secs_f64(),
                                    import_seconds: None,
                                    phase: None,
                                    worker: WorkerAfter::Sound,
                                }),
                            },
                        };
                        if !events.send(event).await {
                            return;
                        }
                    }
                }
                events.send(Event::BatchDone { worker }).await;
            }),
        );
        true
    }
    fn suspend(&mut self, _: WorkerId) {
        unreachable!("SQL cannot request children")
    }
    fn resume(&mut self, _: WorkerId, _: Vec<ChildOutcome<'_>>) {
        unreachable!("SQL cannot request children")
    }
    fn retire(&mut self, worker: WorkerId) {
        if let Some(task) = self.tasks.remove(&worker.0) {
            task.abort()
        }
    }
    fn stop(&mut self, worker: WorkerId) -> Waiting<'static, ()> {
        let task = self.tasks.remove(&worker.0);
        Box::pin(async move {
            if let Some(task) = task {
                task.abort();
                let _ = task.await;
            }
        })
    }
    fn lost(&mut self, worker: WorkerId, _: bool) -> Waiting<'_, Option<String>> {
        self.retire(worker);
        Box::pin(async { None })
    }
    fn shutdown(self: Box<Self>) -> Waiting<'static, ()> {
        Box::pin(async move {
            for task in self.tasks.into_values() {
                task.abort();
                let _ = task.await;
            }
        })
    }
}
