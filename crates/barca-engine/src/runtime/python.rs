//! The Python runtime: a pool of long-lived `python -m barca._worker` processes behind the
//! [`Runtime`] contract. Everything the engine knows of Python is here: starting a worker,
//! the socket it connects to and the protocol on it (`barca_proc::protocol`, the wire tables,
//! the result journal), the step frame ([`frame`]), freezing a worker that called
//! `parallel()` (SIGSTOP, SIGCONT), stopping them all, and telling the process's guard which
//! process groups to stop if this process is killed (`barca_proc::worker_guard`).
//!
//! Workers keep their interpreter (and imported user modules) warm between the phases of a
//! run: the dominant cost of a start is `importlib` and heavy imports, not the fork. They
//! start together and connect in any order, each identified by the `worker_id` in its hello
//! (#560). A worker that calls `parallel()` is stopped where it is and resumed with what its
//! branches returned; the loop decides when, and starts a worker in its place.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::{
    Batch, ChildOutcome, ErrorPhase, Event, Events, Failure, Runtime, Waiting, WorkerAfter,
    WorkerId,
};
use barca_proc::protocol::{
    CoordinatorMessage, FrameReader, ParallelResult, WorkerMessage, write_frame,
};
use barca_proc::worker_guard::Guard;

pub(crate) mod frame;

pub use barca_model::python_content::RUNTIME;

/// What the Python workers of one run are started with.
pub struct PythonConfig {
    pub python: PathBuf,
    /// Names the run's coordination socket.
    pub run_id: String,
    /// Local artifact directory workers write to and read from. Always local:
    /// a separate artifact store is synced by `transfer::TransferClient`.
    /// Set explicitly on every worker so env-separated layouts work
    /// regardless of the coordinator's own environment.
    pub artifact_root: String,
    /// Merged fsspec storage options (JSON), forwarded to workers (for remote
    /// `@sink` destinations).
    pub storage_options_json: Option<String>,
    /// `--agent` (and every run `barca serve` starts): workers announce each module they
    /// import (`[barca] importing <module>`); otherwise they say nothing of their own (#496).
    pub agent_mode: bool,
    pub upload_snapshot_prefix: Option<String>,
    /// Where the run's steps prepare their sinks for the run's publisher (#1006); `None`
    /// when nothing publishes them, and each step writes its own.
    pub sink_staging: Option<String>,
    /// How many bytes of prepared sinks may wait there (`BARCA_SINK_STAGING_BUDGET` for the
    /// workers); `None` is no limit.
    pub sink_staging_budget: Option<u64>,
    /// The run's sinks mode as `BARCA_SINKS` takes it (`off`, `local:<dir>`), for the workers
    /// to refuse a sink write outside it (#1389); `None` when sinks are written as declared.
    pub sinks: Option<String>,
    pub process_memory_budget: Option<u64>,
}

/// How long a worker may take from being started to connecting.
pub(crate) const WORKER_CONNECT_LIMIT: Duration = Duration::from_secs(10);

/// How long a disconnect waits for the worker's exit status. The socket can close a moment
/// before the kernel has finished tearing the process down; a worker that is still alive
/// after this is reported with the plain "worker disconnected" wording.
const EXIT_STATUS_WAIT: Duration = Duration::from_millis(300);

/// A worker that connected: its process, the channel its frames are sent on and the task
/// that reads and writes its socket.
pub(crate) struct WorkerHandle {
    pub(crate) child: Child,
    pub(crate) cmd_tx: mpsc::UnboundedSender<serde_json::Value>,
    pub(crate) _task: JoinHandle<()>,
    /// Whether the worker reads branch results from their artifacts
    /// (`Submit::artifact_results`), set by its I/O task when it calls `parallel()`.
    pub(crate) artifact_results: Arc<AtomicBool>,
}

/// A worker that has been started and has not connected yet.
pub(crate) struct PendingWorker {
    pub(crate) child: Child,
    started: std::time::Instant,
}

/// A process that connected to the coordination socket and negotiated (or failed to).
/// `worker_id` is from its hello, `pid` from the socket (`SO_PEERCRED`).
pub(crate) struct Connection {
    pub(crate) worker_id: Option<usize>,
    pub(crate) pid: Option<u32>,
    pub(crate) stream: Result<UnixStream, String>,
}

/// The task that takes connections, stopped when dropped: a pool dropped on some path that did
/// not shut it down (a long-lived `barca serve` runs many) leaves no task holding its socket.
struct Acceptor(JoinHandle<()>);

impl Drop for Acceptor {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The pool of Python workers of one run.
pub struct PythonPool {
    config: PythonConfig,
    pub(crate) socket_path: PathBuf,
    /// Takes connections to the socket ([`accept_connections`]); stopped at shutdown, or when
    /// the pool is dropped without one.
    acceptor: Acceptor,
    events: Events,
    /// The connections the acceptor took, until [`Runtime::poll`] pairs them with a worker.
    pub(crate) connections: mpsc::UnboundedReceiver<Connection>,
    /// Workers that connected, those stopped in `parallel()` included.
    pub(crate) workers: HashMap<usize, WorkerHandle>,
    /// Workers started and not connected yet, by worker id.
    pub(crate) pending: HashMap<usize, PendingWorker>,
    /// Workers removed from the pool whose kill/wait jobs are still running.
    pub(crate) reaping: Vec<JoinHandle<()>>,
    next_worker_id: usize,
    trace_on: bool,
    /// Stops the workers when this process is killed and can stop nobody (#1352). It is told
    /// each worker's process group after the worker is started ([`PythonPool::guard_started`])
    /// and told to forget it before the worker is reaped ([`reap_if_exited`], [`stop_workers`]).
    pub(crate) guard: Arc<Guard>,
}

/// Where workers claim "first in this run to print this warning": a directory next to the
/// coordination socket. `python/barca/_dedupe.py` derives the same path from `BARCA_SOCKET`.
fn warning_claims_dir(socket_path: &Path) -> PathBuf {
    let mut dir = socket_path.as_os_str().to_owned();
    dir.push(".warnings");
    PathBuf::from(dir)
}

impl PythonPool {
    /// Bind the coordination socket. Workers are started when the loop asks for them.
    /// Must be called from within a tokio runtime context.
    pub fn start(config: PythonConfig, events: Events) -> Result<Self, String> {
        let socket_path = barca_proc::protocol::socket_path(&config.run_id, "main")?;
        std::fs::remove_file(&socket_path).ok();
        let listener = UnixListener::bind(&socket_path).map_err(|e| format!("socket bind: {e}"))?;
        // Best effort: without the directory each worker prints a repeated warning once
        // instead of the run printing it once.
        let claims = warning_claims_dir(&socket_path);
        std::fs::remove_dir_all(&claims).ok();
        std::fs::create_dir_all(&claims).ok();
        let (connected, connections) = mpsc::unbounded_channel();
        let acceptor = Acceptor(tokio::spawn(accept_connections(
            listener,
            connected,
            events.clone(),
        )));
        Ok(Self {
            config,
            socket_path,
            acceptor,
            events,
            connections,
            workers: HashMap::new(),
            pending: HashMap::new(),
            reaping: Vec::new(),
            next_worker_id: 0,
            trace_on: std::env::var("BARCA_TRACE_TIMING").is_ok(),
            guard: Guard::of_process(),
        })
    }

    /// Tell the guard the process groups of the workers that are starting. This can start
    /// the guard (`barca_proc::worker_guard`, "When the guard is started"), so it comes after
    /// the workers have been started: they have an interpreter to start meanwhile, and nothing
    /// waits for the guard.
    pub(crate) fn guard_started(&mut self) {
        let mut groups: Vec<u32> = self.pending.values().map(|p| p.child.id()).collect();
        groups.sort_unstable();
        if groups.is_empty() {
            return;
        }
        let started = std::time::Instant::now();
        self.guard.watch(&groups);
        if self.trace_on {
            barca_model::errln!(
                "[trace]  guard told of {} worker(s) in {:.1}ms",
                groups.len(),
                started.elapsed().as_secs_f64() * 1000.0
            );
        }
    }

    /// Start `cmd` as worker `worker_id`, without waiting for it to connect.
    pub(crate) fn launch(&mut self, mut cmd: Command, worker_id: usize) -> Result<(), String> {
        let started = std::time::Instant::now();
        let child =
            barca_proc::helper_proc::spawn_std(&mut cmd).map_err(|e| format!("spawn: {e}"))?;
        if self.trace_on {
            barca_model::errln!(
                "[trace]  worker {worker_id} process spawned in {:.1}ms",
                started.elapsed().as_secs_f64() * 1000.0
            );
        }
        self.pending
            .insert(worker_id, PendingWorker { child, started });
        Ok(())
    }

    /// A connection arrived: it joins the pool as the worker its hello names (or, without
    /// a `worker_id`, the one whose process it comes from). One that matches no worker still
    /// starting (stopped already, or not barca's) is closed. Returns the worker that joined.
    pub(crate) fn on_connected(&mut self, connection: Connection) -> Option<usize> {
        let Connection {
            worker_id,
            pid,
            stream,
        } = connection;
        let wid = worker_id
            .filter(|id| self.pending.contains_key(id))
            .or_else(|| {
                let pid = pid?;
                self.pending
                    .iter()
                    .find(|(_, p)| p.child.id() == pid)
                    .map(|(&id, _)| id)
            });
        let Some(wid) = wid else {
            if self.trace_on {
                barca_model::errln!(
                    "[trace]  connection from an unknown process (worker id {worker_id:?}, pid {pid:?}) closed"
                );
            }
            return None;
        };
        let pending = self.pending.remove(&wid).expect("matched above");
        let stream = match stream {
            Ok(stream) => stream,
            Err(e) => {
                barca_model::errln!("[barca] failed to spawn worker: worker {wid} {e}");
                self.reap(pending.child, None);
                return None;
            }
        };
        if self.trace_on {
            barca_model::errln!(
                "[trace]  worker {wid} connected (accept) in {:.1}ms",
                pending.started.elapsed().as_secs_f64() * 1000.0
            );
        }
        // Unbounded, so that handing a worker its batch never waits: a worker is sent one
        // batch at a time, and the answer to its `parallel()` call.
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<serde_json::Value>();
        let artifact_results = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn(worker_io_task(
            wid,
            stream,
            cmd_rx,
            self.events.clone(),
            artifact_results.clone(),
        ));
        self.workers.insert(
            wid,
            WorkerHandle {
                child: pending.child,
                cmd_tx,
                _task: task,
                artifact_results,
            },
        );
        Some(wid)
    }

    /// Fail the starting workers whose process has exited, or that have not connected within
    /// [`WORKER_CONNECT_LIMIT`]. Each is reported and reaped. Returns why each failed.
    pub(crate) fn fail_dead_starts(&mut self) -> Vec<String> {
        let mut failed = Vec::new();
        for (&wid, p) in &mut self.pending {
            match reap_if_exited(&mut p.child, &self.guard) {
                Ok(Some(status)) => failed.push((
                    wid,
                    format!("worker {wid} exited before it connected ({status})"),
                )),
                Err(e) => failed.push((
                    wid,
                    format!("worker {wid} exited before it connected (its status could not be read: {e})"),
                )),
                Ok(None) if p.started.elapsed() >= WORKER_CONNECT_LIMIT => failed.push((
                    wid,
                    format!(
                        "timeout waiting for worker {wid} to connect and announce protocol v{}; reinstall barca in this Python environment",
                        barca_proc::protocol::PROTOCOL_VERSION
                    ),
                )),
                Ok(None) => {}
            }
        }
        failed
            .into_iter()
            .map(|(wid, why)| {
                barca_model::errln!("[barca] failed to spawn worker: {why}");
                if let Some(p) = self.pending.remove(&wid) {
                    self.reap(p.child, None);
                }
                why
            })
            .collect()
    }

    /// Stop a worker removed from the pool, off the event loop. Keep its connection
    /// open until exit so normal retirement is not reported as a broken coordinator.
    fn reap(&mut self, child: Child, connection: Option<mpsc::UnboundedSender<serde_json::Value>>) {
        self.reap_then(child, connection, None);
    }

    /// [`Self::reap`] that tells `gone` once the worker and its process group are stopped and
    /// the worker is reaped.
    fn reap_then(
        &mut self,
        mut child: Child,
        connection: Option<mpsc::UnboundedSender<serde_json::Value>>,
        gone: Option<tokio::sync::oneshot::Sender<()>>,
    ) {
        self.reaping.retain(|task| !task.is_finished());
        let guard = self.guard.clone();
        self.reaping.push(tokio::task::spawn_blocking(move || {
            graceful_kill(&mut child, &guard);
            drop(connection);
            if let Some(gone) = gone {
                let _ = gone.send(());
            }
        }));
    }
}

impl Runtime for PythonPool {
    fn start_workers(&mut self, n: usize) -> usize {
        for started in 0..n {
            let wid = self.next_worker_id;
            self.next_worker_id += 1;
            let cmd = worker_command(&self.config, &self.socket_path, wid);
            if let Err(e) = self.launch(cmd, wid) {
                barca_model::errln!("[barca] failed to spawn worker: {e}");
                self.guard_started();
                return started + 1;
            }
        }
        self.guard_started();
        n
    }

    fn starting(&self) -> usize {
        self.pending.len()
    }

    /// A connection that fails its handshake starts nobody new here: a worker that cannot
    /// start would be started over and over. A worker that is starting fails when its process
    /// exits or its deadline passes, whichever comes first.
    fn poll(&mut self) -> Vec<WorkerId> {
        let mut joined = Vec::new();
        while let Ok(connection) = self.connections.try_recv() {
            joined.extend(self.on_connected(connection).map(WorkerId));
        }
        if !self.pending.is_empty() {
            self.fail_dead_starts();
        }
        joined
    }

    fn dispatch(&mut self, worker: WorkerId, batch: Batch<'_>) -> bool {
        let Some(handle) = self.workers.get(&worker.0) else {
            return false;
        };
        let steps: Vec<serde_json::Value> = batch.work.iter().map(frame::build_step_json).collect();
        let msg = if let Some(call) = &batch.call {
            // A batched call (RFC-0013): its keys go together, as one call of the function.
            let mut msg = crate::wire::encode_steps(&steps);
            msg["call"] = serde_json::json!({"id": call.id});
            if call.drop_extra_keys {
                msg["call"]["extra_keys"] = serde_json::json!("drop");
            }
            if let Some(columns) = call.sort_by {
                msg["call"]["sort_by"] = serde_json::json!(columns);
            }
            msg
        } else if let [step] = steps.as_slice() {
            serde_json::json!({"type": "execute", "step": crate::wire::normalize_step(step)})
        } else {
            crate::wire::encode_steps(&steps)
        };
        // An error: the worker's I/O task is gone. Its `Gone` does no further harm.
        handle.cmd_tx.send(msg).is_ok()
    }

    fn suspend(&mut self, worker: WorkerId) {
        #[cfg(unix)]
        if let Some(handle) = self.workers.get(&worker.0) {
            // SAFETY: plain syscall on a child this pool started.
            unsafe {
                libc::kill(handle.child.id() as i32, libc::SIGSTOP);
            }
        }
    }

    fn resume(&mut self, worker: WorkerId, children: Vec<ChildOutcome<'_>>) {
        let Some(handle) = self.workers.get(&worker.0) else {
            return;
        };
        #[cfg(unix)]
        // SAFETY: plain syscall on a child this pool started.
        unsafe {
            libc::kill(handle.child.id() as i32, libc::SIGCONT);
        }
        // Tell the caller how each branch ended (`branch_result`).
        let artifact_results = handle.artifact_results.load(Ordering::Relaxed);
        let results: Vec<ParallelResult> = children
            .into_iter()
            .map(|outcome| {
                let artifact = outcome.map(|a| a.and_then(|a| serde_json::to_value(a).ok()));
                branch_result(
                    artifact.as_ref().map(Option::as_ref).map_err(|e| *e),
                    artifact_results,
                )
            })
            .collect();
        let response = CoordinatorMessage::ParallelResponse { results };
        let _ = handle
            .cmd_tx
            .send(serde_json::to_value(&response).unwrap_or_default());
    }

    fn retire(&mut self, worker: WorkerId) {
        if let Some(handle) = self.workers.remove(&worker.0) {
            self.reap(handle.child, Some(handle.cmd_tx));
        }
    }

    fn stop(&mut self, worker: WorkerId) -> Waiting<'static, ()> {
        // Dropped without a word when the pool does not have the worker: the answer ends.
        let (gone, is_gone) = tokio::sync::oneshot::channel();
        if let Some(handle) = self.workers.remove(&worker.0) {
            self.reap_then(handle.child, Some(handle.cmd_tx), Some(gone));
        }
        Box::pin(async move {
            let _ = is_gone.await;
        })
    }

    fn lost(&mut self, worker: WorkerId, running: bool) -> Waiting<'_, Option<String>> {
        Box::pin(async move {
            let mut handle = self.workers.remove(&worker.0)?;
            // A stopped process is not reported by `try_wait` (no WUNTRACED), so a worker
            // frozen in `parallel()` is only named here once it has really exited.
            let status = if running {
                reap_briefly(&mut handle.child, &self.guard).await
            } else {
                None
            };
            self.reap(handle.child, Some(handle.cmd_tx));
            exit_words(status)
        })
    }

    /// Gracefully terminate every worker and remove the socket. Runs on the
    /// blocking pool because this polls for exit between SIGTERM and SIGKILL.
    ///
    /// Signals every worker up front and then polls them all together for one
    /// shared 200ms grace window, rather than the previous sequential
    /// SIGTERM-then-sleep(200ms)-then-check per worker — that cost
    /// `pool_size * 200ms` in the common case (every worker still mid-cleanup
    /// at the first `try_wait()`, right after its own SIGTERM), which for a
    /// default `pool_size` of 4 meant shutdown alone could take ~800ms
    /// regardless of how little work the run actually did (confirmed via
    /// `BARCA_TRACE_TIMING=1` — see benchmarks/RESULTS.md's docker-harness
    /// re-run notes).
    fn shutdown(self: Box<Self>) -> Waiting<'static, ()> {
        Box::pin(async move {
            let this = *self;
            drop(this.acceptor);
            let workers = this.workers;
            let pending = this.pending;
            let guard = this.guard;
            let kill_task = tokio::task::spawn_blocking(move || {
                let mut children: Vec<Child> = Vec::with_capacity(workers.len() + pending.len());
                children.extend(pending.into_values().map(|p| p.child));
                // Keep the command channels open until TERM has ended the workers: closing
                // them first races a noisy "executor disconnected" against normal shutdown.
                let mut connections = Vec::with_capacity(workers.len());
                for w in workers.into_values() {
                    children.push(w.child);
                    connections.push(w.cmd_tx);
                }
                stop_workers(&mut children, &guard);
                drop(connections);
            });
            let _ = kill_task.await;
            // Rejected starts and retired/replaced workers have already left the pool.
            // Their off-loop cleanup still belongs to this run, including at CLI exit.
            for task in this.reaping {
                let _ = task.await;
            }
            std::fs::remove_file(&this.socket_path).ok();
            std::fs::remove_dir_all(warning_claims_dir(&this.socket_path)).ok();
        })
    }
}

// ─── The socket ───────────────────────────────────────────────────────────────

/// Take every connection to the coordination socket, each negotiated in a task of its own so
/// that one slow or silent process holds up no other. Ends when the pool drops its handle.
async fn accept_connections(
    listener: UnixListener,
    connected: mpsc::UnboundedSender<Connection>,
    events: Events,
) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            // Transient (out of descriptors): a worker still starting is failed by its
            // deadline if this does not clear.
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        };
        let connected = connected.clone();
        let events = events.clone();
        tokio::spawn(async move {
            let mut stream = stream;
            let pid = stream
                .peer_cred()
                .ok()
                .and_then(|c| c.pid())
                .and_then(|p| u32::try_from(p).ok());
            let negotiated = tokio::time::timeout(
                WORKER_CONNECT_LIMIT,
                barca_proc::protocol::accept_hello(&mut stream, "worker"),
            )
            .await;
            let (worker_id, stream) = match negotiated {
                Ok(Ok(hello)) => (
                    hello
                        .get("worker_id")
                        .and_then(serde_json::Value::as_u64)
                        .and_then(|id| usize::try_from(id).ok()),
                    Ok(stream),
                ),
                Ok(Err(e)) => (None, Err(format!("connection/protocol: {e}"))),
                // The worker's own start deadline reports this.
                Err(_) => return,
            };
            if connected
                .send(Connection {
                    worker_id,
                    pid,
                    stream,
                })
                .is_ok()
            {
                events.send(Event::Poll).await;
            }
        });
    }
}

/// What the loop is told of one message from worker `worker_id`. `None` for a heartbeat,
/// which changes nothing.
fn event_of(worker_id: usize, msg: WorkerMessage, artifact_results: &AtomicBool) -> Option<Event> {
    let worker = WorkerId(worker_id);
    Some(match msg {
        WorkerMessage::StepCompleted { node_id, artifact } => Event::Completed {
            worker,
            step: node_id,
            artifact,
        },
        WorkerMessage::StepError {
            node_id,
            error_type,
            message,
            traceback,
            elapsed,
            import_seconds,
            worker_continues,
            retry_fresh,
            phase,
        } => {
            // The full picture: exception type, message, and the (barca-frame-filtered)
            // traceback from the worker.
            let mut error = format!("{error_type}: {message}");
            if !traceback.trim().is_empty() {
                error.push('\n');
                error.push_str(&traceback);
            }
            // A step that raised leaves its worker sound, and the worker goes on with its
            // batch (#523). One that may not be sound (a failed import, `sys.exit()`, still
            // running past its timeout) is stopped, and so is one whose duckdb database is
            // invalidated, which fails the step through no fault of its own (#1083).
            let worker_after = if retry_fresh {
                WorkerAfter::Spoiled(format!(
                    "duckdb invalidated its worker's database ({error_type})"
                ))
            } else if worker_continues {
                WorkerAfter::Sound
            } else {
                WorkerAfter::Unsound
            };
            Event::Failed {
                worker,
                step: node_id,
                failure: Box::new(Failure {
                    error,
                    // The attempt's traceback is part of the step's stderr, as Python
                    // would have printed it.
                    log: Some(traceback_lines(&error_type, &message, &traceback).join("\n")),
                    elapsed,
                    import_seconds,
                    phase: phase.as_deref().and_then(ErrorPhase::parse),
                    worker: worker_after,
                }),
            }
        }
        WorkerMessage::StepSkipped {
            node_id,
            reason,
            elapsed,
        } => Event::Skipped {
            worker,
            step: node_id,
            reason,
            elapsed,
        },
        WorkerMessage::Blocked { node_id, reason } => Event::Blocked {
            worker,
            step: node_id,
            reason,
        },
        WorkerMessage::Submit {
            items,
            artifact_results: by_artifact,
        } => {
            artifact_results.store(by_artifact, Ordering::Relaxed);
            Event::Children {
                worker,
                // A worker names a branch as `<file>:<function>`, which is the base of its
                // step id and, read as Python content, what it does.
                children: items
                    .into_iter()
                    .map(|item| super::Child {
                        invoke: barca_model::python_content::branch(&item.fn_ref),
                        base: item.fn_ref,
                        args: item.args,
                        kwargs: item.kwargs,
                    })
                    .collect(),
            }
        }
        WorkerMessage::Heartbeat => return None,
        // A line of user stdout or stderr, stamped with when the worker wrote it.
        WorkerMessage::Log {
            node_id,
            line,
            stream,
            t,
        } => Event::Log {
            step: node_id,
            line,
            stream,
            t,
        },
        WorkerMessage::RepeatedWarnings { counts } => Event::Repeated { counts },
    })
}

/// One worker's socket: frames in, as events for the loop; commands out.
pub(crate) async fn worker_io_task(
    worker_id: usize,
    mut stream: UnixStream,
    mut cmd_rx: mpsc::UnboundedReceiver<serde_json::Value>,
    events: Events,
    artifact_results: Arc<AtomicBool>,
) {
    let gone = || Event::Gone {
        worker: WorkerId(worker_id),
    };
    let mut journal: Option<crate::result_journal::ResultJournal> = None;
    // The read races commands to send: a FrameReader keeps a partly received frame when a
    // command wins (#1001).
    let mut frames = FrameReader::new();
    loop {
        tokio::select! {
            result = frames.next::<_, serde_json::Value>(&mut stream) => {
                // File receipts can be ahead of socket consumption. Only publish a
                // counted prefix after its earlier stdout frames were consumed. Submit
                // blocks the producer, and EOF follows all complete socket frames.
                let through = match &result {
                    Ok(Some(frame)) if frame["type"] == "result_checkpoint" => frame.get("completed").and_then(serde_json::Value::as_u64).and_then(|n| usize::try_from(n).ok()),
                    Ok(Some(frame)) if frame["type"] == "results" => frame["node_ids"].as_array().map(Vec::len),
                    Ok(Some(frame)) if frame["type"] == "submit" => Some(usize::MAX),
                    Ok(None) | Err(_) => Some(usize::MAX),
                    _ => None,
                };
                if let (Some(receipts), Some(count)) = (journal.as_mut(), through) {
                    let Ok(messages) = receipts.read_through(count) else {
                        events.send(gone()).await;
                        break;
                    };
                    for msg in messages {
                        if let Some(event) = event_of(worker_id, msg, &artifact_results)
                            && !events.send(event).await { return; }
                    }
                }
                match result {
                    Ok(Some(frame)) => {
                        if frame["type"] == "result_checkpoint" { continue; }
                        let batched = frame["type"] == "results";
                        let messages = if batched { crate::wire::decode_results(&frame) }
                            else if matches!(frame["type"].as_str(), Some("step_completed" | "step_error" | "blocked")) { Err("v3 results require a compact result frame".into()) }
                            else { serde_json::from_value(frame).map(|message| vec![message]).map_err(|e| e.to_string()) };
                        let Ok(messages) = messages else {
                            events.send(gone()).await;
                            break;
                        };
                        for msg in messages {
                            let accepted = match journal.as_mut() {
                                Some(receipts) => receipts.accept(&msg), None => Ok(true),
                            };
                            match accepted {
                                Ok(false) => continue,
                                Ok(true) => {},
                                Err(_) => { events.send(gone()).await; return; }
                            }
                            if let Some(event) = event_of(worker_id, msg, &artifact_results)
                                && !events.send(event).await { return; }
                        }
                        if batched && journal.take().is_some() && !events.send(Event::BatchDone { worker: WorkerId(worker_id) }).await { return; }
                    }
                    Ok(None) | Err(_) => {
                        events.send(gone()).await;
                        break;
                    }
                }
            }
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(mut msg) => {
                        if msg["type"] == "execute_batch" {
                            match crate::result_journal::ResultJournal::new(&mut msg) {
                                Ok(receipts) => journal = Some(receipts),
                                Err(_) => { events.send(gone()).await; break; }
                            }
                        }
                        if write_frame(&mut stream, &msg).await.is_err() {
                            events.send(gone()).await;
                            break;
                        }
                    }
                    None => break,
                }
            }
        }
    }
}

// ─── Starting a worker ────────────────────────────────────────────────────────

/// The command that starts worker `worker_id` against the socket at `socket_path`.
pub(crate) fn worker_command(
    config: &PythonConfig,
    socket_path: &Path,
    worker_id: usize,
) -> Command {
    let mut cmd = barca_proc::helper_proc::python_module_std(
        &config.python,
        "barca._worker",
        config.storage_options_json.as_deref(),
    );
    cmd.arg("--daemon")
        .env("BARCA_SOCKET", socket_path.to_str().unwrap_or(""))
        .env("BARCA_WORKER", "1")
        .env(
            "BARCA_WORKER_CACHE_RSS_BYTES",
            config
                .process_memory_budget
                .map_or_else(|| "off".into(), |n| n.to_string()),
        )
        .env("BARCA_WORKER_ID", worker_id.to_string())
        .env("BARCA_ARTIFACT_URI", &config.artifact_root)
        // A step's own print() output goes to barca's stderr, never stdout: stdout carries
        // only barca's result, so `barca run ... | jq` works when steps print.
        // Both streams are one destination, as they always were; when barca's stderr is a
        // pipe it is a pipe barca owns, so a reader that leaves cannot fail the step or
        // kill a process it starts (`barca_model::term`, "What barca's child processes write to").
        .stdout(barca_model::term::child_output())
        .stderr(barca_model::term::child_output())
        .stdin(Stdio::null());

    if config.agent_mode {
        cmd.env("BARCA_WORKER_AGENT", "1");
    } else {
        cmd.env_remove("BARCA_WORKER_AGENT");
    }
    if let Some(prefix) = &config.upload_snapshot_prefix {
        cmd.env("BARCA_UPLOAD_SNAPSHOT_PREFIX", prefix);
    } else {
        cmd.env_remove("BARCA_UPLOAD_SNAPSHOT_PREFIX");
    }
    if let Some(staging) = &config.sink_staging {
        cmd.env("BARCA_SINK_STAGING", staging);
    } else {
        cmd.env_remove("BARCA_SINK_STAGING");
    }
    match config.sink_staging_budget {
        Some(bytes) => cmd.env("BARCA_SINK_STAGING_BUDGET", bytes.to_string()),
        None => cmd.env_remove("BARCA_SINK_STAGING_BUDGET"),
    };
    match &config.sinks {
        Some(setting) => cmd.env(barca_model::sinks_mode::ENV_VAR, setting),
        None => cmd.env_remove(barca_model::sinks_mode::ENV_VAR),
    };

    // Keep each worker and its inherited descendants in a private group for shutdown.
    // The coordinator owns terminal cancellation (and, for serve, the drain deadline).
    #[cfg(unix)]
    {
        barca_proc::helper_proc::start_outside_the_job(&mut cmd);
        cmd.env_remove("BARCA_JOB_PGID");
    }
    cmd
}

// ─── Process lifecycle ────────────────────────────────────────────────────────

/// The exit status of a worker whose socket closed, polled without blocking for up to
/// [`EXIT_STATUS_WAIT`]. `None` when the process has not exited by then.
pub(crate) async fn reap_briefly(
    child: &mut Child,
    guard: &Guard,
) -> Option<std::process::ExitStatus> {
    let deadline = std::time::Instant::now() + EXIT_STATUS_WAIT;
    loop {
        match reap_if_exited(child, guard) {
            Ok(Some(status)) => return Some(status),
            Ok(None) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            _ => return None,
        }
    }
}

/// `Child::try_wait` for a worker: every reap of one that may still be the guard's to stop
/// goes through here or through [`stop_workers`]. A worker that has exited is looked at
/// without being reaped first, and the guard is told to forget its group before it is reaped:
/// once it is, its pid, which is its group's id, can be given to another process, and the
/// guard must not hold it then (`barca_proc::worker_guard`, "Why a group id is never somebody
/// else's").
pub(crate) fn reap_if_exited(
    child: &mut Child,
    guard: &Guard,
) -> std::io::Result<Option<std::process::ExitStatus>> {
    // SAFETY: plain syscall; `info` is a valid, zeroed `siginfo_t`. WNOWAIT leaves the child
    // to be reaped by `try_wait` below.
    let exited = unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        let found = libc::waitid(
            libc::P_PID,
            child.id() as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        );
        // An error: reaped already, and `try_wait` has its status.
        found != 0 || info.si_pid() != 0
    };
    if !exited {
        return Ok(None);
    }
    guard.forget(child.id());
    child.try_wait()
}

/// The name of a signal that ends a worker, `signal N` for one not listed.
pub(crate) fn signal_name(signal: i32) -> String {
    let name = match signal {
        libc::SIGKILL => "SIGKILL",
        libc::SIGSEGV => "SIGSEGV",
        libc::SIGTERM => "SIGTERM",
        libc::SIGABRT => "SIGABRT",
        libc::SIGBUS => "SIGBUS",
        libc::SIGFPE => "SIGFPE",
        libc::SIGILL => "SIGILL",
        libc::SIGINT => "SIGINT",
        libc::SIGHUP => "SIGHUP",
        libc::SIGQUIT => "SIGQUIT",
        libc::SIGPIPE => "SIGPIPE",
        libc::SIGXCPU => "SIGXCPU",
        libc::SIGXFSZ => "SIGXFSZ",
        libc::SIGUSR1 => "SIGUSR1",
        libc::SIGUSR2 => "SIGUSR2",
        libc::SIGALRM => "SIGALRM",
        libc::SIGSYS => "SIGSYS",
        libc::SIGTRAP => "SIGTRAP",
        _ => return format!("signal {signal}"),
    };
    name.to_string()
}

/// A failed attempt as Python prints an uncaught exception: the traceback (barca's frames left
/// out of a failure in user code) under its header, then `ErrorType: message`. Recorded as the step's stderr lines.
pub(crate) fn traceback_lines(error_type: &str, message: &str, traceback: &str) -> Vec<String> {
    let mut lines = Vec::new();
    if !traceback.trim().is_empty() {
        lines.push("Traceback (most recent call last):".to_string());
        lines.extend(traceback.lines().map(str::to_string));
    }
    let mut last = format!("{error_type}: {message}");
    if message.is_empty() {
        last = error_type.to_string();
    }
    lines.extend(last.lines().map(str::to_string));
    lines
}

/// How a worker that disconnected ended, for the error of the step it was running: the exit
/// status when there is one, so a worker killed by the kernel reads as such and not as a bare
/// disconnect (#433). `None` when the process has not exited.
pub(crate) fn exit_words(status: Option<std::process::ExitStatus>) -> Option<String> {
    use std::os::unix::process::ExitStatusExt;
    let status = status?;
    let how = match (status.signal(), status.code()) {
        (Some(libc::SIGKILL), _) => "SIGKILL (possibly the OOM killer)".to_string(),
        (Some(sig), _) => signal_name(sig),
        (None, Some(code)) => format!("code {code}"),
        (None, None) => return None,
    };
    Some(format!("exited with {how}"))
}

/// Stop a worker and its inherited process group, even if the leader already exited.
pub(crate) fn graceful_kill(child: &mut Child, guard: &Guard) {
    stop_workers(std::slice::from_mut(child), guard);
}

/// One shared grace window for all groups. Reaping a leader does not establish that its
/// descendants exited: keep signalling its original PGID through the KILL escalation.
///
/// The guard forgets each group before its leader is reaped. For the rest of the grace the
/// leader's descendants are this function's alone to stop: a coordinator killed in those
/// 200 ms leaves a process that ignored SIGTERM running.
fn stop_workers(children: &mut [Child], guard: &Guard) {
    #[cfg(unix)]
    {
        for child in children.iter() {
            signal_worker(child, libc::SIGCONT);
            signal_worker(child, libc::SIGTERM);
        }
        let deadline = std::time::Instant::now() + Duration::from_millis(200);
        loop {
            let mut alive = false;
            for child in children.iter_mut() {
                let leader_alive = !matches!(reap_if_exited(child, guard), Ok(Some(_)));
                // SAFETY: a negative PID addresses only the private group created at spawn.
                let group_alive = unsafe { libc::kill(-(child.id() as i32), 0) == 0 };
                alive |= leader_alive || group_alive;
            }
            if !alive || std::time::Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        for child in children.iter() {
            signal_worker(child, libc::SIGKILL);
        }
    }
    for child in children {
        guard.forget(child.id());
        if !matches!(child.try_wait(), Ok(Some(_))) {
            let _ = child.kill();
        }
        let _ = child.wait();
    }
}

#[cfg(unix)]
fn signal_worker(child: &Child, signal: i32) {
    // Never discover a group with getpgid here: user code could have moved the leader.
    // The group we own is the original PID, not the server's or another job's group.
    // SAFETY: plain syscall; Child IDs are positive and the spawn creates PGID == PID.
    unsafe {
        libc::kill(-(child.id() as i32), signal);
    }
}

// ─── parallel() ───────────────────────────────────────────────────────────────

/// What the step that called `parallel()` is told about one branch.
///
/// `outcome` is the branch's recorded artifact when it finished, or its error when it failed.
///
/// A branch that finished is answered with where its artifact is, and the calling worker
/// reads it with the code that reads any step's input: whatever a step can return, a branch
/// can return. (A small JSON result has no file: the branch's worker sent its text, which is
/// passed on as it is.) Nothing of a result is read or interpreted here. The coordinator used to read the file itself and pass the value inline, which
/// it could do for JSON only: any other value (a set, a date, a DataFrame: written as pickle
/// or parquet) reached the caller as `None`, with no error (#285), and a JSON value went
/// through this process's JSON types on the way (an integer beyond 64 bits arrived as a
/// float, a dict with its keys sorted, a NaN as `None`).
///
/// A worker that did not ask for artifact results (a barca Python package from before this
/// change, run by this binary) still gets JSON values inline. A value that cannot be passed
/// that way is an error for that worker, not `None`.
pub(crate) fn branch_result(
    outcome: Result<Option<&serde_json::Value>, &str>,
    artifact_results: bool,
) -> ParallelResult {
    let artifact = match outcome {
        Ok(artifact) => artifact,
        Err(error) => {
            return ParallelResult::Error {
                error: error.to_string(),
            };
        }
    };
    let field = |name: &str| {
        artifact
            .and_then(|a| a.get(name))
            .and_then(|v| v.as_str())
            .filter(|v| !v.is_empty())
    };
    if !artifact_results || artifact.is_some_and(|a| a.get("json").is_some()) {
        return ParallelResult::Error {
            error:
                "branch results require artifact file references in the worker protocol; reinstall barca"
                    .into(),
        };
    }
    let (Some(format), Some(path)) = (field("format"), field("path")) else {
        return ParallelResult::Error {
            error: "the branch finished but did not report its result file".into(),
        };
    };
    ParallelResult::Ok {
        artifact: barca_proc::protocol::BranchArtifact {
            path: path.to_string(),
            format: format.to_string(),
            frame_type: field("frame_type").map(str::to_string),
        },
    }
}

#[cfg(test)]
mod tests;
