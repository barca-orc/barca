//! Launching the transfer helper: the process, its socket and its hello.

use super::io::io_task;
use super::{ArtifactLayout, Failed, Request, TransferClient, UploadProgress};
use barca_model::BarcaError;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UnixListener;
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// A transfer helper that has been started and has not connected yet.
///
/// The helper is started early so its start-up overlaps planning. A background task accepts its
/// connection and completes the hello as soon as the helper connects; [`Self::connect`] takes
/// the stream and starts the I/O loop. Whatever happens in between, the helper does not outlive
/// this value: [`Self::stop`] stops it and waits for it to be gone, and dropping the value kills
/// it on the spot. So a command that fails or is cancelled before its helper was ever used
/// leaves no process behind to find the socket gone.
pub struct Launching {
    pub(super) child: Child,
    /// The helper's lifeline (see [`barca_proc::helper_proc::give_lifeline`]). Kept out of `child`,
    /// whose `wait` would close it.
    pub(super) lifeline: Option<tokio::process::ChildStdin>,
    pub(super) socket_path: PathBuf,
    pub(super) layout: ArtifactLayout,
    /// Accepts the helper's connection and hello (10 seconds from connect, not from planning).
    pub(super) hello: JoinHandle<Result<tokio::net::UnixStream, String>>,
}

impl Launching {
    pub(super) fn start(
        mut cmd: Command,
        socket_path: PathBuf,
        layout: ArtifactLayout,
    ) -> Result<Self, BarcaError> {
        std::fs::remove_file(&socket_path).ok();
        let listener = UnixListener::bind(&socket_path)
            .map_err(|e| BarcaError::Other(format!("transfer socket bind: {e}")))?;
        barca_proc::helper_proc::shield_from_ctrl_c(&mut cmd);
        barca_proc::helper_proc::give_lifeline(&mut cmd);
        cmd.env("BARCA_SOCKET", &socket_path)
            // Its warnings go to barca's stderr, through the pipe barca owns when that could
            // lose its reader (`barca_model::term`).
            .stdout(Stdio::inherit())
            .stderr(barca_model::term::child_output())
            .kill_on_drop(true);
        let mut child = barca_proc::helper_proc::spawn(&mut cmd).map_err(|e| {
            std::fs::remove_file(&socket_path).ok();
            BarcaError::Other(format!("failed to spawn transfer helper: {e}"))
        })?;
        // One line per helper process, so a test can count them (#593).
        if std::env::var_os("BARCA_TRACE_TIMING").is_some() {
            barca_model::errln!("[trace]  transfer helper started");
        }
        let hello = tokio::spawn(async move { accept(&listener).await });
        Ok(Self {
            lifeline: child.stdin.take(),
            child,
            socket_path,
            layout,
            hello,
        })
    }

    /// Wait for the helper's hello task (started in [`Self::start`]) and begin the I/O loop.
    pub async fn connect(mut self) -> Result<TransferClient, BarcaError> {
        let accepted = tokio::select! {
            hello = &mut self.hello => match hello {
                Ok(Ok(stream)) => Ok(stream),
                Ok(Err(why)) => Err(why),
                Err(join) => Err(format!("transfer helper hello task failed: {join}")),
            },
            status = self.child.wait() => Err(format!(
                "transfer helper exited before connecting ({}) — is barca installed \
                 with the extras for this artifact store?",
                status.map(|s| s.to_string()).unwrap_or_else(|e| e.to_string())
            )),
        };
        let stream = match accepted {
            Ok(stream) => stream,
            Err(why) => {
                self.stop().await;
                return Err(BarcaError::Other(why));
            }
        };
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let io_task = tokio::spawn(io_task(stream, req_rx));
        Ok(TransferClient {
            layout: self.layout,
            child: Some(self.child),
            _lifeline: self.lifeline,
            req_tx,
            io_task: Some(io_task),
            deferred: None,
            socket_path: self.socket_path,
            next_id: 0,
            uploads_queued: 0,
            tally: Arc::default(),
            drained: UploadProgress::default(),
            queued_bytes: 0,
            uploads: VecDeque::new(),
            settled: Vec::new(),
            fetches: HashMap::new(),
            wake: super::client::WakeOnDrop::default(),
        })
    }

    /// Stop the helper, which may still be starting, and return once it is gone.
    pub async fn stop(mut self) {
        if !self.hello.is_finished() {
            self.hello.abort();
            let _ = self.hello.await;
        }
        barca_proc::helper_proc::stop(&mut self.child).await;
        std::fs::remove_file(&self.socket_path).ok();
    }
}

/// Take the helper's connection from `listener` and check its hello (10 seconds at most).
async fn accept(listener: &UnixListener) -> Result<tokio::net::UnixStream, String> {
    let accepted = tokio::time::timeout(Duration::from_secs(10), async {
        let (mut stream, _) = listener.accept().await?;
        barca_proc::protocol::accept_hello(&mut stream, "transfer").await?;
        Ok::<_, std::io::Error>(stream)
    })
    .await;
    match accepted {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(e)) => Err(format!("transfer helper connection/protocol: {e}")),
        Err(_) => Err(format!(
            "timeout waiting for transfer helper to connect and announce protocol v{}; \
             reinstall barca in this Python environment",
            barca_proc::protocol::PROTOCOL_VERSION
        )),
    }
}

/// Answer every request, now and later, with `message`: the helper could not be started.
pub(super) async fn fail_all(mut req_rx: mpsc::UnboundedReceiver<Request>, message: String) {
    req_rx.close();
    while let Some(Request { reply, .. }) = req_rx.recv().await {
        let _ = reply.send(Err(Failed {
            message: message.clone(),
            attempts: 0,
            missing: false,
        }));
    }
}
