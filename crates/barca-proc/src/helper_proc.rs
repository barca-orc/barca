//! Starting and stopping barca's child processes: the Python helpers (`barca._transfer`,
//! `barca._state`) and everything else it runs.
//!
//! Ctrl-C in a terminal is delivered to every process of the foreground job, helpers
//! included. What it means for a run is decided in one place, the coordinator: it cancels the
//! run, records it and stops its helpers. A helper that acted on the interrupt itself would
//! exit under a coordinator that is still waiting on it (the wait would then be reported as a
//! failed transfer, not as a cancellation) and would print a `KeyboardInterrupt` traceback.
//!
//! So helpers are started where the terminal's Ctrl-C does not reach them
//! ([`shield_from_ctrl_c`]) and are stopped by the coordinator with SIGTERM ([`stop`]), which
//! they answer by removing the temp files they were writing and exiting. A helper that the
//! terminal cannot interrupt must not outlive a coordinator that was killed, so each also gets
//! a lifeline ([`give_lifeline`]).
//!
//! Every child process of barca, helpers and workers alike, is started through [`spawn`] or
//! [`spawn_std`]: one at a time. That includes the children its tests start: a test that
//! started one on its own would bring back, inside the test process, the race the lock removes
//! (#293). `tests::every_child_process_is_started_through_this_module` fails on a `.spawn()`,
//! `.output()` or `.status()` anywhere else in `crates/`.

use std::time::Duration;
use tokio::process::{Child, Command};

/// Build a Python module command with the storage options shared by workers and helpers.
/// Process lifetime and stdio stay with the caller because helpers use different protocols.
pub fn python_module_std(
    python: &std::path::Path,
    module: &str,
    storage_options: Option<&str>,
) -> std::process::Command {
    let mut cmd = std::process::Command::new(python);
    cmd.args(["-m", module]);
    // This credential belongs to the coordinator's HTTP client, not user-code workers or
    // artifact/metadata helpers. Store credentials have their separate configuration below.
    cmd.env_remove("BARCA_SERVER_TOKEN");
    if let Some(options) = storage_options {
        cmd.env("BARCA_STORAGE_OPTIONS", options);
    }
    cmd
}

/// Async variant of [`python_module_std`].
pub fn python_module(
    python: &std::path::Path,
    module: &str,
    storage_options: Option<&str>,
) -> Command {
    python_module_std(python, module, storage_options).into()
}

/// Start a child process. Only one is started at a time, across the whole program.
///
/// Starting a child with a pipe (its stdout, its lifeline) creates the pipe first and marks
/// it close-on-exec second, where the system cannot do both in one step (macOS has no
/// `pipe2`). A second child started by another thread in between inherits the pipe's ends.
/// If that second child lives long, the pipe never reaches end-of-file: a wait for the first
/// child's output lasts as long as the second child does. Barca starts the state helper (its
/// output is read to the end) while it starts the transfer helper, which lives for the whole
/// run and which the run stops only at its own end: about one `barca get` in a thousand with
/// an artifact store hung for ever in its first pull. Started one at a time, no child can
/// inherit what was made for another.
pub fn spawn(cmd: &mut Command) -> std::io::Result<Child> {
    let _one_at_a_time = barca_model::spawn_lock::SPAWNING
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    cmd.spawn()
}

pub use barca_model::spawn_lock::{output_std, spawn_std};

/// How long a helper gets to clean up after SIGTERM before it is killed.
pub(crate) const STOP_GRACE: Duration = Duration::from_secs(2);

/// Start `cmd` in a process group of its own. The terminal sends Ctrl-C to the foreground
/// process group, which is the coordinator's, so the helper never sees it: not while the
/// interpreter starts either, since the group is set when the process is created.
///
/// Why not an ignored SIGINT set before `exec` (what this did at first): that needs a
/// `pre_exec` hook, which makes the standard library start the child with `fork` and wait on
/// a pipe of its own to learn that `exec` happened, and that pipe can be inherited by a child
/// started at the same instant just like the ones [`spawn`] describes. A process group is
/// set by `posix_spawn` itself, with no hook and no pipe.
pub fn shield_from_ctrl_c(cmd: &mut Command) {
    cmd.process_group(0);
}

/// Start a worker where the terminal's Ctrl-C does not reach it while it starts.
///
/// A worker belongs in the terminal's job: while it runs a step, Ctrl-C is meant to reach the
/// step's code. But a Ctrl-C that arrives while the interpreter is still starting ends the
/// worker with a `KeyboardInterrupt` traceback before any of barca's Python code can prevent
/// it. So a worker starts like a helper, in a process group of its own ([`shield_from_ctrl_c`]
/// explains why a group and not an ignored signal: it keeps `posix_spawn`), and is told the
/// coordinator's group in `BARCA_JOB_PGID`. Once its own handling of the signal is in place it
/// moves itself into that group (`python/barca/_worker.py`, `_join_the_job`), and from then
/// on gets Ctrl-C like any process of the job.
///
/// (This was a `pre_exec` hook that ignored SIGINT. It made every worker start through
/// `fork`, about 1 ms slower each, and it left the signal ignored in a way the worker could
/// not tell from a barca that was itself started with SIGINT ignored.)
#[cfg(unix)]
pub fn start_outside_the_job(cmd: &mut std::process::Command) {
    use std::os::unix::process::CommandExt;
    cmd.process_group(0);
    // SAFETY: plain syscall.
    cmd.env("BARCA_JOB_PGID", unsafe { libc::getpgrp() }.to_string());
}

/// Give `cmd` a lifeline: its stdin is a pipe whose other end only this process holds, and
/// `BARCA_LIFELINE=stdin` tells the helper to watch it (`barca._lifeline`). When this process
/// is gone, however it went (`kill -9` included), the pipe reaches end-of-file and the helper
/// removes its temp files and exits. A helper the terminal cannot interrupt needs this: nobody
/// else would stop it.
///
/// The caller must keep the child's stdin handle open for as long as the helper should live.
pub fn give_lifeline(cmd: &mut Command) {
    cmd.env("BARCA_LIFELINE", "stdin")
        .stdin(std::process::Stdio::piped());
}

/// Ask the process `pid` to stop (SIGTERM). The caller keeps waiting on it.
pub(crate) fn terminate(pid: u32) {
    // SAFETY: plain syscall; a pid that is gone is an error we ignore.
    unsafe {
        libc::kill(pid as i32, libc::SIGTERM);
    }
}

/// Kill the process `pid` (SIGKILL). The caller keeps waiting on it.
pub(crate) fn kill(pid: u32) {
    // SAFETY: plain syscall; a pid that is gone is an error we ignore.
    unsafe {
        libc::kill(pid as i32, libc::SIGKILL);
    }
}

/// Stop a helper: SIGTERM, up to [`STOP_GRACE`] for it to clean up and exit, then SIGKILL.
pub async fn stop(child: &mut Child) {
    if let Some(pid) = child.id() {
        terminate(pid);
        if tokio::time::timeout(STOP_GRACE, child.wait()).await.is_ok() {
            return;
        }
    }
    let _ = child.kill().await;
}

pub enum OutputFailed {
    Spawn(std::io::Error),
    TimedOut(std::time::Duration),
    Cancelled,
}

/// Run a finite helper with a lifeline, bounded lifetime, and captured output.
///
/// The helper is stopped, and the call fails, when `cancel` fires or when it is still running
/// after `limit`. Stopped means asked to stop (SIGTERM, on which it removes the temp file it
/// was writing), waited for, and killed if it is still there after
/// [`crate::helper_proc::STOP_GRACE`]: the call does not return while the helper is alive.
/// Dropping the call kills the helper.
///
/// Like every helper it is started out of reach of the terminal's Ctrl-C, which is the
/// coordinator's to act on, and with a lifeline, so that it exits by itself if this process is
/// killed (see [`crate::helper_proc`]).
pub async fn run_to_output(
    mut cmd: Command,
    cancel: Option<&barca_model::CancellationToken>,
    limit: Option<std::time::Duration>,
) -> Result<std::process::Output, OutputFailed> {
    crate::helper_proc::shield_from_ctrl_c(&mut cmd);
    crate::helper_proc::give_lifeline(&mut cmd);
    cmd.stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let mut child = crate::helper_proc::spawn(&mut cmd).map_err(OutputFailed::Spawn)?;
    let pid = child.id();
    // Held until the helper is done or told to stop: `wait_with_output` would close it at
    // once.
    let lifeline = child.stdin.take();
    let output = child.wait_with_output();
    tokio::pin!(output);
    let cancelled = async {
        match cancel {
            Some(c) => c.cancelled().await,
            None => std::future::pending().await,
        }
    };
    let timed_out = async {
        match limit {
            Some(limit) => tokio::time::sleep(limit).await,
            None => std::future::pending().await,
        }
    };
    let why = tokio::select! {
        // A helper that has finished is never reported as stopped: if the interrupt and the
        // end of an upload arrive together, the upload happened.
        biased;
        out = &mut output => return out.map_err(OutputFailed::Spawn),
        _ = cancelled => OutputFailed::Cancelled,
        _ = timed_out => OutputFailed::TimedOut(limit.expect("a limit that passed")),
    };
    // The lifeline stays open while the helper is asked to stop: it has one way out at a
    // time, the orderly one (SIGTERM unwinds through its cleanup).
    if let Some(pid) = pid {
        let grace = crate::helper_proc::STOP_GRACE;
        crate::helper_proc::terminate(pid);
        if tokio::time::timeout(grace, &mut output).await.is_err() {
            crate::helper_proc::kill(pid);
            // A killed process is gone at once. Its output could only stay open if it had
            // handed its pipes to a child of its own; do not wait for that for ever.
            let _ = tokio::time::timeout(grace, &mut output).await;
        }
    }
    drop(lifeline);
    Err(why)
}

/// Kept at its old path for callers outside the crate.
pub use barca_model::process::Until;

/// The reason a state helper failed: its last `error: ...` line (what `python -m barca._state`
/// prints), else its last non-empty line. Library warnings printed before it (google-auth's
/// quota-project notice, deprecation warnings) are dropped so they never reach the error.
/// Why [`run_json`] failed. Each caller words it: the helpers' callers report failures
/// differently (a note on a shape, an infra error, a store that could not be asked).
pub enum JsonFailed {
    /// The helper could not be started.
    Spawn(std::io::Error),
    /// Writing the request or reading the answer failed.
    Io(std::io::Error),
    /// No answer within the limit; the helper was killed.
    TimedOut(Duration),
    /// The helper exited with an error; its stderr.
    Exited(Vec<u8>),
    /// The answer was not the JSON expected.
    Invalid(serde_json::Error),
}

/// Run a Python helper that reads one JSON document (`request`) on stdin and answers with one
/// JSON document on stdout (`barca._inspect`, `barca._value`, `barca._sql`, `barca._state stat`).
/// With a `limit`, a helper still running after it fails the call, and `cmd` should be
/// `kill_on_drop` so that it is killed. Started through [`spawn`].
pub async fn run_json<T: serde::de::DeserializeOwned>(
    mut cmd: Command,
    request: &serde_json::Value,
    limit: Option<Duration>,
) -> Result<T, JsonFailed> {
    use tokio::io::AsyncWriteExt;
    cmd.stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = spawn(&mut cmd).map_err(JsonFailed::Spawn)?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| JsonFailed::Io(std::io::Error::other("no stdin")))?;
    stdin
        .write_all(request.to_string().as_bytes())
        .await
        .map_err(JsonFailed::Io)?;
    drop(stdin);
    let out = match limit {
        Some(limit) => tokio::time::timeout(limit, child.wait_with_output())
            .await
            .map_err(|_| JsonFailed::TimedOut(limit))?,
        None => child.wait_with_output().await,
    }
    .map_err(JsonFailed::Io)?;
    if !out.status.success() {
        return Err(JsonFailed::Exited(out.stderr));
    }
    serde_json::from_slice(&out.stdout).map_err(JsonFailed::Invalid)
}

/// The last line of a helper's stderr, as `barca._inspect`, `barca._value` and `barca._sql`
/// report an error.
pub fn last_line(stderr: &[u8]) -> String {
    String::from_utf8_lossy(stderr)
        .lines()
        .last()
        .unwrap_or("exited with an error")
        .to_string()
}

pub fn helper_cause(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let lines: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    lines
        .iter()
        .rev()
        .find_map(|l| l.strip_prefix("error: "))
        .or_else(|| lines.last().copied())
        .unwrap_or("the state helper exited with an error")
        .to_string()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod until_tests;
