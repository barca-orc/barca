#[test]
fn helper_cause_drops_library_warnings() {
    let stderr = b"/x/google/auth/_default.py:113: UserWarning: Your application has \
authenticated using end user credentials\n  warnings.warn(_CLOUD_SDK_CREDENTIALS_WARNING)\n\
error: RefreshError: Reauthentication is needed.\n";
    assert_eq!(
        super::helper_cause(stderr),
        "RefreshError: Reauthentication is needed."
    );
    assert_eq!(super::helper_cause(b"\n  boom  \n"), "boom");
    assert_eq!(
        super::helper_cause(b""),
        "the state helper exited with an error"
    );
}

use super::{OutputFailed as HelperFailed, run_to_output as run_helper};
use std::path::Path;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

/// A helper that stalls is stopped at its limit; one that finishes in time is not
/// disturbed.
#[cfg(unix)]
#[tokio::test]
async fn a_helper_that_outlives_its_limit_is_killed_and_reported() {
    let dir = tempfile::tempdir().unwrap();
    let pid_file = dir.path().join("pid");
    let script = format!("echo $$ > {}; exec sleep 30", pid_file.display());
    let mut stalled = Command::new("sh");
    stalled.arg("-c").arg(&script);
    let started = std::time::Instant::now();
    let limit = std::time::Duration::from_millis(500);
    let failed = run_helper(stalled, None, Some(limit)).await;
    assert!(matches!(failed, Err(HelperFailed::TimedOut(l)) if l == limit));
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
    // The process is gone, not left downloading.
    let pid: i64 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while barca_model::process::pid_alive(pid) && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        !barca_model::process::pid_alive(pid),
        "the stalled helper is still running"
    );

    let mut quick = Command::new("sh");
    quick.arg("-c").arg("echo done");
    let out = run_helper(quick, None, Some(std::time::Duration::from_secs(30))).await;
    assert_eq!(out.ok().map(|o| o.stdout), Some(b"done\n".to_vec()));
}

/// A script that writes its pid to `pid_file` and then does `then`.
fn script(pid_file: &Path, then: &str) -> Command {
    let mut cmd = Command::new("sh");
    cmd.arg("-c")
        .arg(format!("echo $$ > {}; {then}", pid_file.display()));
    cmd
}

async fn pid_in(pid_file: &Path) -> i64 {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Ok(pid) = std::fs::read_to_string(pid_file)
            .unwrap_or_default()
            .trim()
            .parse()
        {
            return pid;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the helper never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// A cancelled command must not return while a helper it started is alive: nothing may be
/// left to finish a transfer, or to print, after the command has reported its outcome.
#[cfg(unix)]
#[tokio::test]
async fn a_cancelled_helper_is_gone_when_the_call_returns() {
    let dir = tempfile::tempdir().unwrap();
    for (name, then) in [
        ("obeys", "exec sleep 30"),
        // Ignores SIGTERM: killed once the grace period is over.
        ("deaf", "trap '' TERM; while :; do sleep 0.05; done"),
    ] {
        let pid_file = dir.path().join(name);
        let cancel = CancellationToken::new();
        let (seen, stop) = (pid_file.clone(), cancel.clone());
        let canceller = tokio::spawn(async move {
            let pid = pid_in(&seen).await;
            stop.cancel();
            pid
        });
        let failed = run_helper(script(&pid_file, then), Some(&cancel), None).await;
        assert!(matches!(failed, Err(HelperFailed::Cancelled)), "{name}");
        let pid = canceller.await.unwrap();
        assert!(
            !barca_model::process::pid_alive(pid),
            "{name}: alive after the call returned"
        );
    }
}

/// The terminal's Ctrl-C does not reach helpers, and a coordinator that is killed cannot
/// stop them. Each is given a lifeline instead: its stdin is a pipe that closes with the
/// coordinator.
#[cfg(unix)]
#[tokio::test]
async fn a_helper_is_started_in_its_own_group_and_with_a_lifeline() {
    let dir = tempfile::tempdir().unwrap();
    let pid_file = dir.path().join("pid");
    // Checks the lifeline variable, then becomes `cat`, which ends only when its stdin
    // does: the pipe run_helper holds open.
    let helper = script(&pid_file, "test \"$BARCA_LIFELINE\" = stdin && exec cat");
    let cancel = CancellationToken::new();
    let run = run_helper(helper, Some(&cancel), None);
    tokio::pin!(run);
    let pid = tokio::select! {
        _ = &mut run => panic!("the helper ended although its lifeline is open"),
        pid = pid_in(&pid_file) => pid,
    };
    // Still running a moment later: its stdin is not at its end.
    let still = tokio::time::timeout(std::time::Duration::from_millis(300), &mut run).await;
    assert!(
        still.is_err(),
        "the helper ended although its lifeline is open"
    );
    assert!(barca_model::process::pid_alive(pid));
    // In a group of its own (its pid), not the one the terminal's Ctrl-C goes to.
    // SAFETY: plain syscalls.
    let (group, ours) = unsafe { (libc::getpgid(pid as i32), libc::getpgrp()) };
    assert_eq!(i64::from(group), pid);
    assert_ne!(group, ours);
    cancel.cancel();
    assert!(matches!(run.await, Err(HelperFailed::Cancelled)));
    assert!(!barca_model::process::pid_alive(pid));
}
