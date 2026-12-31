//! Local graph documents can run trusted SQL in a separate DuckDB process per query.
//! Workers are slots. No interpreter or database is shared between calls.
use super::*;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;

pub const RUNTIME: &str = "duckdb";

pub struct Pool {
    events: Events,
    root: PathBuf,
    next: usize,
    ready: Vec<WorkerId>,
    tasks: HashMap<usize, JoinHandle<()>>,
}

impl Pool {
    pub fn new(events: Events, root: PathBuf) -> Self {
        Self {
            events,
            root,
            next: 0,
            ready: vec![],
            tasks: HashMap::new(),
        }
    }
}

fn literal(path: &str) -> String {
    format!("'{}'", path.replace('\'', "''"))
}

struct Query {
    sql: String,
    path: PathBuf,
    timeout: u32,
}

impl Query {
    fn prepare(root: &std::path::Path, work: Work<'_>) -> Result<Self, String> {
        let mut sql = String::new();
        for (name, input) in work.inputs {
            let Input::Artifact(path) = input else {
                return Err("DuckDB needs ordinary Parquet inputs".into());
            };
            let view = name.replace('"', "\"\"");
            sql.push_str(&format!("CREATE TEMP VIEW \"{view}\" AS SELECT * FROM read_parquet({}, hive_partitioning=false);\n", literal(path)));
        }
        let query = work.invoke.content["sql"]
            .as_str()
            .ok_or("missing DuckDB sql")?;
        sql.push_str(&format!(
            "COPY (\n{}\n)",
            query.trim().trim_end_matches(';')
        ));
        let relative = barca_model::artifact_rel_path(
            &work.step.base,
            work.run_hash.ok_or("missing run hash")?,
            ".parquet",
        );
        Ok(Self {
            sql,
            path: root.join(relative),
            timeout: work.timeout_seconds,
        })
    }

    async fn execute(self) -> Result<ArtifactRef, String> {
        let start = Instant::now();
        let dir = self.path.parent().unwrap();
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        let temp = tempfile::NamedTempFile::new_in(dir).map_err(|e| e.to_string())?;
        let statement = format!(
            "{} TO {} (FORMAT PARQUET)",
            self.sql,
            literal(&temp.path().to_string_lossy())
        );
        let mut command = tokio::process::Command::new("duckdb");
        command.kill_on_drop(true).args([
            "-batch",
            "-bail",
            "-init",
            "/dev/null",
            "-c",
            &statement,
        ]);
        use std::process::Stdio;
        command
            .env_remove("BARCA_SERVER_TOKEN")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        barca_proc::helper_proc::shield_from_ctrl_c(&mut command);
        let child = barca_proc::helper_proc::spawn(&mut command)
            .map_err(|e| format!("cannot start duckdb on PATH: {e}"))?;
        let output = if self.timeout == 0 {
            child.wait_with_output().await
        } else {
            tokio::time::timeout(
                Duration::from_secs(self.timeout.into()),
                child.wait_with_output(),
            )
            .await
            .map_err(|_| format!("DuckDB query timed out after {}s", self.timeout))?
        }
        .map_err(|e| format!("waiting for DuckDB: {e}"))?;
        if !output.status.success() {
            return Err(format!(
                "DuckDB {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        let size_bytes = std::fs::metadata(temp.path())
            .map_err(|e| e.to_string())?
            .len();
        if size_bytes == 0 {
            return Err("DuckDB produced no Parquet artifact".into());
        }
        temp.persist(&self.path).map_err(|e| e.to_string())?;
        Ok(ArtifactRef {
            path: self.path.to_string_lossy().into_owned(),
            format: "parquet".into(),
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
        let jobs: Vec<_> = batch
            .work
            .into_iter()
            .map(|work| (work.step.display(), Query::prepare(&self.root, work)))
            .collect();
        let events = self.events.clone();
        self.tasks.insert(
            worker.0,
            tokio::spawn(async move {
                for (step, job) in jobs {
                    let start = Instant::now();
                    let result = match job {
                        Ok(query) => query.execute().await,
                        Err(e) => Err(e),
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
