//! Publishing the sinks of the steps that ran (#1006, #1158).
//!
//! A step prepares its `@sink`s as local files in the run's sink staging directory and
//! reports them with its result (`status: "prepared"`, `barca/_sinks.py`). The step is then
//! computed: its slot is free and its dependents start. This hands each prepared sink to one
//! `python -m barca._sinks publish` process for the run, which moves the files to the sink's
//! path while the steps go on, several sinks at once. The run waits for it at its end.
//!
//! A sink that is not published (its destination refused it, the run was cancelled first)
//! fails neither its step nor the run: the step's result is recorded, the sink is owed, and
//! the next run publishes it from the step's cached artifact (`republish`).

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// What became of one prepared sink.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Published {
    /// The step's display id.
    pub(super) node_id: String,
    /// The sink path as declared in `@sink(...)`.
    pub(super) sink: String,
    /// Why it was not published; `None` when it was.
    pub(super) error: Option<String>,
    /// How long the publisher took over it.
    pub(super) seconds: f64,
}

#[derive(Debug, serde::Deserialize)]
struct Answer {
    id: usize,
    status: String,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    seconds: f64,
}

struct Running {
    requests: mpsc::UnboundedSender<String>,
    /// Taken once awaited: a finished task is not awaited twice.
    writer: Option<JoinHandle<()>>,
    reader: Option<JoinHandle<()>>,
    child: tokio::process::Child,
}

pub(crate) struct SinkPublisher {
    python: PathBuf,
    storage_options: Option<String>,
    /// The run's sinks mode as `BARCA_SINKS` takes it: the publisher refuses a path outside
    /// it (#1389). `None` when sinks are written as declared.
    sinks: Option<String>,
    /// `.barca/staging/<pid>/sinks-<run id>`: named for this process, so the cleanup of dead
    /// processes' staging never takes a sink that waits to be published.
    staging: PathBuf,
    running: Option<Running>,
    local: Vec<JoinHandle<()>>,
    /// Every sink handed over, by request id.
    sent: Vec<(String, String)>,
    answers: Arc<Mutex<Vec<Answer>>>,
    /// Why the publisher could not be started; every sink is then owed.
    start_error: Option<String>,
}

/// Where the sinks of `run_id` wait to be published.
pub(crate) fn staging_dir(run_id: &str) -> std::io::Result<PathBuf> {
    Ok(std::env::current_dir()?
        .join(".barca/staging")
        .join(std::process::id().to_string())
        .join(format!("sinks-{run_id}")))
}

pub(super) fn local_file(path: &str) -> bool {
    !path.contains("://")
}

/// Compare in bounded memory and replace atomically beside the destination.
pub(super) fn publish_local(source: &Path, path: &Path) -> std::io::Result<()> {
    use std::io::Read;
    let dest = if path.is_symlink() {
        path.canonicalize()?
    } else {
        path.to_owned()
    };
    let dir = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(dir)?;
    let mut src = std::fs::File::open(source)?;
    if let Ok(mut old) = std::fs::File::open(&dest)
        && old.metadata()?.len() == src.metadata()?.len()
    {
        let mut a = [0; 32768];
        let mut b = [0; 32768];
        loop {
            let len = src.read(&mut a)?;
            if len == 0 {
                return Ok(());
            }
            old.read_exact(&mut b[..len])?;
            if a[..len] != b[..len] {
                break;
            }
        }
    }
    let tmp = tempfile::NamedTempFile::new_in(dir)?;
    std::fs::copy(source, tmp.path())?;
    tmp.persist(dest)?;
    Ok(())
}

impl SinkPublisher {
    pub(crate) fn new(
        python: &Path,
        storage_options: Option<&str>,
        sinks: Option<String>,
        staging: PathBuf,
    ) -> Self {
        Self {
            sinks,
            python: python.to_path_buf(),
            storage_options: storage_options.map(str::to_string),
            staging,
            running: None,
            local: Vec::new(),
            sent: Vec::new(),
            answers: Arc::default(),
            start_error: None,
        }
    }

    fn start(&mut self) {
        let mut cmd = barca_proc::helper_proc::python_module(
            &self.python,
            "barca._sinks",
            self.storage_options.as_deref(),
        );
        match &self.sinks {
            Some(setting) => cmd.env(barca_model::sinks_mode::ENV_VAR, setting),
            None => cmd.env_remove(barca_model::sinks_mode::ENV_VAR),
        };
        cmd.arg("publish")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(barca_model::term::child_output())
            .kill_on_drop(true);
        let mut child = match barca_proc::helper_proc::spawn(&mut cmd) {
            Ok(child) => child,
            Err(e) => {
                self.start_error = Some(format!("the sink publisher did not start: {e}"));
                return;
            }
        };
        let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
            self.start_error = Some("the sink publisher has no pipes".to_string());
            return;
        };
        let (requests, mut queued) = mpsc::unbounded_channel::<String>();
        // Its stdin ends when the last request is written: it finishes what it has and exits.
        let writer = tokio::spawn(async move {
            while let Some(line) = queued.recv().await {
                if stdin.write_all(line.as_bytes()).await.is_err()
                    || stdin.write_all(b"\n").await.is_err()
                    || stdin.flush().await.is_err()
                {
                    break;
                }
            }
        });
        let answers = self.answers.clone();
        let reader = tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Ok(answer) = serde_json::from_str::<Answer>(&line) {
                    answers
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push(answer);
                }
            }
        });
        self.running = Some(Running {
            requests,
            writer: Some(writer),
            reader: Some(reader),
            child,
        });
    }

    /// A SQL file sink is already encoded. Keep the publication independent
    /// of the worker and feed failures through the same owed-sink ledger.
    pub(crate) fn submit_parquet(&mut self, node: &str, item: &serde_json::Value) {
        let Some(path) = item["path"].as_str().filter(|p| local_file(p)) else {
            return self.submit(node, item);
        };
        if self.sinks.is_some() || item["publish"]["staged"].as_str().is_none() {
            return self.submit(node, item);
        }
        let staged = PathBuf::from(item["publish"]["staged"].as_str().unwrap());
        let dest = PathBuf::from(path);
        let dataset = item["publish"]["declaration"].clone();
        let step = node.to_owned();
        let id = self.sent.len();
        self.sent.push((
            node.to_owned(),
            item["sink"].as_str().unwrap_or(path).to_owned(),
        ));
        let answers = self.answers.clone();
        self.local.push(tokio::task::spawn_blocking(move || {
            let start = std::time::Instant::now();
            let result = if dataset.is_null() {
                publish_local(&staged, &dest)
            } else {
                serde_json::from_value(dataset)
                    .map_err(std::io::Error::other)
                    .and_then(|decl| {
                        barca_engine::runtime::duckdb::dataset::publish(&staged, &decl, &step)
                    })
            };
            let error = result.err().map(|e| e.to_string());
            let _ = std::fs::remove_file(staged);
            answers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(Answer {
                    id,
                    status: if error.is_some() { "error" } else { "ok" }.into(),
                    error,
                    seconds: start.elapsed().as_secs_f64(),
                });
        }));
    }

    /// Hand over one sink a step prepared: the outcome object the worker reported for it.
    pub(crate) fn submit(&mut self, node_id: &str, prepared: &serde_json::Value) {
        let sink = prepared
            .get("sink")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let id = self.sent.len();
        self.sent.push((node_id.to_string(), sink));
        if self.running.is_none() && self.start_error.is_none() {
            self.start();
        }
        let Some(running) = &self.running else {
            return;
        };
        // What the publisher needs: how to publish it, and what its answer is about.
        let mut request = prepared
            .get("publish")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        if let Some(object) = request.as_object_mut() {
            object.insert("id".into(), id.into());
            object.insert("node_id".into(), node_id.into());
            for key in ["sink", "path", "size_bytes"] {
                if let Some(value) = prepared.get(key) {
                    object.insert(key.into(), value.clone());
                }
            }
        }
        // A publisher that is gone leaves the sink unanswered, which `finish` reports as owed.
        running.requests.send(request.to_string()).ok();
    }

    /// How many sinks were handed over and have no answer yet.
    pub(crate) fn waiting(&self) -> usize {
        let answered = self
            .answers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len();
        self.sent.len().saturating_sub(answered)
    }

    /// Wait for every sink handed over. Dropping the future (a cancel) leaves the publisher
    /// to [`Self::stop`].
    pub(crate) async fn drain(&mut self) {
        while let Some(job) = self.local.last_mut() {
            let _ = job.await;
            self.local.pop();
        }
        let Some(running) = self.running.as_mut() else {
            return;
        };
        // Closing the channel ends the writer, which closes the publisher's stdin.
        let (closed, _) = mpsc::unbounded_channel();
        drop(std::mem::replace(&mut running.requests, closed));
        if let Some(writer) = running.writer.as_mut() {
            writer.await.ok();
            running.writer = None;
        }
        if let Some(reader) = running.reader.as_mut() {
            reader.await.ok();
            running.reader = None;
        }
        running.child.wait().await.ok();
    }

    /// Stop the publisher and say what became of each sink: an unanswered one was not
    /// published, for `why`.
    pub(super) async fn stop(&mut self, why: &str) -> Vec<Published> {
        if let Some(mut running) = self.running.take() {
            running.child.start_kill().ok();
            running.child.wait().await.ok();
            if let Some(writer) = running.writer.take() {
                writer.abort();
            }
            // The publisher is gone: its output ends, with every answer it wrote.
            if let Some(reader) = running.reader.take() {
                reader.await.ok();
            }
        }
        let mut answers: Vec<Option<Answer>> = (0..self.sent.len()).map(|_| None).collect();
        for answer in self
            .answers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .drain(..)
        {
            let id = answer.id;
            if let Some(slot) = answers.get_mut(id) {
                *slot = Some(answer);
            }
        }
        let unanswered = self.start_error.clone().unwrap_or_else(|| why.to_string());
        let published = std::mem::take(&mut self.sent)
            .into_iter()
            .zip(answers)
            .map(|((node_id, sink), answer)| match answer {
                Some(answer) => Published {
                    node_id,
                    sink,
                    error: (answer.status != "ok").then(|| {
                        answer
                            .error
                            .unwrap_or_else(|| "the sink publisher reported a failure".to_string())
                    }),
                    seconds: answer.seconds,
                },
                None => Published {
                    node_id,
                    sink,
                    error: Some(unanswered.clone()),
                    seconds: 0.0,
                },
            })
            .collect();
        std::fs::remove_dir_all(&self.staging).ok();
        published
    }
}

impl Drop for SinkPublisher {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.staging).ok();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn publisher(dir: &Path) -> SinkPublisher {
        SinkPublisher::new(Path::new("python3"), None, None, dir.join("sinks-r1"))
    }

    #[tokio::test]
    async fn a_publisher_that_never_started_owes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut p = publisher(dir.path());
        assert_eq!(p.waiting(), 0);
        p.drain().await;
        assert_eq!(p.stop("the run was cancelled").await, vec![]);
    }

    #[tokio::test]
    async fn a_sink_without_an_answer_is_owed_for_the_given_reason() {
        let dir = tempfile::tempdir().unwrap();
        let mut p = publisher(dir.path());
        // No process: the sink is recorded as handed over, and nothing answers.
        p.start_error = Some("the sink publisher did not start: no python".to_string());
        p.submit(
            "pipeline.py:scored[retailer=r1]",
            &serde_json::json!({"sink": "s3://bucket/scored/", "status": "prepared"}),
        );
        assert_eq!(p.waiting(), 1);
        p.drain().await;
        assert_eq!(
            p.stop("the run was cancelled").await,
            vec![Published {
                node_id: "pipeline.py:scored[retailer=r1]".to_string(),
                sink: "s3://bucket/scored/".to_string(),
                error: Some("the sink publisher did not start: no python".to_string()),
                seconds: 0.0,
            }]
        );
    }
}
