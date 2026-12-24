//! The guard's protocol and the coordinator's handle on it, with real processes.

use super::*;
use std::os::unix::process::{CommandExt, ExitStatusExt};

/// A process in a group of its own, as a worker is. `script` is run by `sh`.
fn group(script: &str) -> Child {
    let mut cmd = Command::new("/bin/sh");
    cmd.args(["-c", script])
        .stdin(Stdio::null())
        .process_group(0);
    crate::helper_proc::spawn_std(&mut cmd).unwrap()
}

fn pipe() -> (std::fs::File, std::fs::File) {
    let (read, write) = std::io::pipe().unwrap();
    (
        std::fs::File::from(std::os::fd::OwnedFd::from(read)),
        std::fs::File::from(std::os::fd::OwnedFd::from(write)),
    )
}

/// What the guard holds when the pipe ends, after `lines`.
fn told_after(lines: &str) -> BTreeSet<libc::pid_t> {
    let (read, mut write) = pipe();
    write.write_all(lines.as_bytes()).unwrap();
    drop(write);
    read_told(read.as_raw_fd())
}

#[test]
fn the_guard_holds_what_it_was_told_and_not_told_to_forget() {
    assert_eq!(told_after(""), BTreeSet::new());
    assert_eq!(told_after("+41\n+42\n+43\n-42\n"), BTreeSet::from([41, 43]));
    // Told again after it was forgotten, forgotten twice, forgotten before it was told.
    assert_eq!(
        told_after("+41\n-41\n+41\n-42\n-42\n+43\n-43\n"),
        BTreeSet::from([41])
    );
}

/// A line the guard cannot read as one names nobody. Above all not group 0 (the guard's own
/// group), group 1 or a negative id: `kill(-1, ..)` is every process the user has.
#[test]
fn the_guard_takes_no_group_a_worker_cannot_have() {
    // SAFETY: plain syscall.
    let own = unsafe { libc::getpgrp() };
    let lines = format!("+0\n+1\n+-1\n+-41\n41\n+\n+4x\n +41\n+41 \n\n+{own}\n+99999999999\n+41");
    assert_eq!(told_after(&lines), BTreeSet::new(), "{lines:?}");
}

/// A line is taken when it is complete, however the bytes arrive.
#[test]
fn the_guard_reads_lines_across_reads() {
    let (read, mut write) = pipe();
    let reader = std::thread::spawn(move || read_told(read.as_raw_fd()));
    for chunk in ["+4", "1\n+", "42", "\n", "-4", "1\n"] {
        write.write_all(chunk.as_bytes()).unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(write);
    assert_eq!(reader.join().unwrap(), BTreeSet::from([42]));
}

/// The end of the pipe: the groups told are stopped, a stopped one included and one that
/// ignores SIGTERM after the grace; a group the guard was told to forget is left alone.
#[test]
fn the_end_of_the_pipe_stops_the_groups_told_and_no_other() {
    let mut plain = group("exec sleep 60");
    let mut frozen = group("exec sleep 60");
    // Its `sleep` holds the write end of this pipe, and nobody else does.
    let mut deaf = {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "trap '' TERM; sleep 60 & wait"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .process_group(0);
        crate::helper_proc::spawn_std(&mut cmd).unwrap()
    };
    let mut deaf_out = deaf.stdout.take().unwrap();
    let mut forgotten = group("exec sleep 60");
    // SAFETY: plain syscall on a child of this test.
    unsafe {
        libc::kill(frozen.id() as i32, libc::SIGSTOP);
    }
    // Give `deaf` the time to install its trap.
    std::thread::sleep(Duration::from_millis(300));
    let told = told_after(&format!(
        "+{}\n+{}\n+{}\n+{}\n-{}\n",
        plain.id(),
        frozen.id(),
        deaf.id(),
        forgotten.id(),
        forgotten.id()
    ));
    let started = Instant::now();
    stop_groups(told, GRACE);
    let took = started.elapsed();
    assert_eq!(plain.wait().unwrap().signal(), Some(libc::SIGTERM));
    assert_eq!(frozen.wait().unwrap().signal(), Some(libc::SIGTERM));
    assert_eq!(deaf.wait().unwrap().signal(), Some(libc::SIGKILL));
    assert!(
        took >= GRACE,
        "SIGKILL came before the grace was over: {took:?}"
    );
    assert!(
        matches!(forgotten.try_wait(), Ok(None)),
        "a forgotten group was signalled"
    );
    // The `sleep` of `deaf`, in its group, is gone with it: the pipe it held ends. Not
    // `kill(-group, 0)`, which also finds a process that is dead and not reaped yet, and
    // the `sleep` is reaped by process 1, late or (in a container without an init) never.
    let (ended, held) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut rest = Vec::new();
        let _ = ended.send(std::io::Read::read_to_end(&mut deaf_out, &mut rest));
    });
    assert!(
        held.recv_timeout(Duration::from_secs(10)).is_ok(),
        "a process of a stopped group is left"
    );
    let _ = forgotten.kill();
    let _ = forgotten.wait();
}

/// Groups that end on SIGTERM do not cost the grace.
#[test]
fn the_guard_does_not_wait_for_groups_that_are_gone() {
    let mut children: Vec<Child> = (0..3).map(|_| group("exec sleep 60")).collect();
    let told = children.iter().map(|c| c.id() as libc::pid_t).collect();
    let reaper = std::thread::spawn(move || {
        for child in &mut children {
            let _ = child.wait();
        }
    });
    let started = Instant::now();
    stop_groups(told, Duration::from_secs(20));
    assert!(started.elapsed() < Duration::from_secs(10));
    reaper.join().unwrap();
}

/// A stand-in for the guard program: writes what it reads to `log`, and `end` at the end.
fn stand_in(dir: &std::path::Path) -> (Arc<Guard>, PathBuf) {
    stand_in_after(dir, Duration::ZERO)
}

fn stand_in_after(dir: &std::path::Path, delay: Duration) -> (Arc<Guard>, PathBuf) {
    let log = dir.join("log");
    let script = format!(
        "while read line; do echo \"$line\" >> {log}; done; echo end >> {log}",
        log = log.display()
    );
    let guard = Guard::started_as("/bin/sh".into(), vec!["-c".into(), script.into()], delay);
    (Arc::new(guard), log)
}

fn log_is(log: &std::path::Path, want: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let got = std::fs::read_to_string(log).unwrap_or_default();
        if got == want {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the guard read {got:?}, not {want:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Whether `pid` is a child of this process that has not been reaped (running or a zombie).
fn is_unreaped_child(pid: u32) -> bool {
    // SAFETY: plain syscall; WNOWAIT reaps nothing.
    unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        ) == 0
    }
}

#[test]
fn the_coordinator_tells_its_guard_once_and_reaps_it() {
    let dir = tempfile::tempdir().unwrap();
    let (guard, log) = stand_in(dir.path());
    assert_eq!(guard.pid(), None, "a guard was started before any worker");
    guard.forget(41);
    assert_eq!(guard.pid(), None, "forgetting started a guard");
    guard.watch(&[41, 42]);
    let pid = guard.pid().expect("the first worker starts the guard");
    guard.watch(&[42, 43]);
    guard.forget(42);
    guard.forget(42);
    guard.forget(7);
    assert_eq!(guard.pid(), Some(pid), "one guard for the process");
    log_is(&log, "+41\n+42\n+43\n-42\n");
    guard.forget(41);
    guard.forget(43);
    guard.finish();
    // The pipe ended, and the guard is not left, running or as a zombie.
    log_is(&log, "+41\n+42\n+43\n-42\n-41\n-43\nend\n");
    assert_eq!(guard.pid(), None);
    assert!(!is_unreaped_child(pid), "the guard was not reaped");
    guard.finish();
}

/// A guard somebody killed is replaced when the next worker starts, and the new one is told
/// every group that is still to be stopped.
#[test]
fn a_guard_that_died_is_started_again_with_what_is_left() {
    let dir = tempfile::tempdir().unwrap();
    let (guard, log) = stand_in(dir.path());
    guard.watch(&[41, 42]);
    guard.forget(41);
    log_is(&log, "+41\n+42\n-41\n");
    let first = guard.pid().unwrap();
    // SAFETY: plain syscall on the guard this test started.
    unsafe {
        libc::kill(first as i32, libc::SIGKILL);
    }
    // Until it has exited, without reaping it: that is the coordinator's to do.
    // SAFETY: plain syscall; WNOWAIT reaps nothing.
    unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        libc::waitid(
            libc::P_PID,
            first as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOWAIT,
        );
    }
    std::fs::remove_file(&log).unwrap();
    guard.watch(&[43]);
    let second = guard.pid().expect("a guard in place of the dead one");
    assert_ne!(first, second);
    assert!(!is_unreaped_child(first), "the dead guard was not reaped");
    log_is(&log, "+42\n+43\n");
    guard.finish();
    assert!(!is_unreaped_child(second));
}

/// A guard that is stopped takes no line once its pipe is full. The coordinator does not
/// wait for it: a guard it cannot tell to forget a group is killed, so that it never acts on
/// that group.
#[test]
fn a_guard_that_takes_no_line_is_killed_not_waited_for() {
    let guard = Arc::new(Guard::started_as(
        "/bin/sh".into(),
        vec!["-c".into(), "exec sleep 60".into()],
        Duration::ZERO,
    ));
    guard.watch(&[41]);
    let pid = guard.pid().unwrap();
    let started = Instant::now();
    // A pipe holds 64 KiB at most on the systems barca runs on: far fewer than these lines.
    for group in 100_000..140_000 {
        guard.watch(&[group]);
        guard.forget(group);
        if guard.pid() != Some(pid) {
            break;
        }
    }
    assert!(started.elapsed() < Duration::from_secs(20));
    assert_ne!(guard.pid(), Some(pid), "the full pipe was never noticed");
    assert!(
        !is_unreaped_child(pid),
        "the guard was not killed and reaped"
    );
    guard.finish();
}

#[test]
fn no_guard_is_started_without_a_program() {
    let guard = Arc::new(Guard::none());
    guard.watch(&[41]);
    assert_eq!(guard.pid(), None);
    guard.forget(41);
    guard.finish();
}

/// A program that cannot be started is reported once, and not tried again for every worker.
#[test]
fn a_guard_that_cannot_be_started_is_given_up_on() {
    let guard = Arc::new(Guard::started_as(
        "/nonexistent/barca-guard".into(),
        Vec::new(),
        Duration::ZERO,
    ));
    guard.watch(&[41]);
    guard.watch(&[42]);
    assert_eq!(guard.pid(), None);
    assert!(guard.state().failed);
    guard.finish();
}

/// The guard is started a while after the first worker, not with it: a command that is over
/// before then starts none, and pays for none.
#[test]
fn the_guard_is_started_after_its_delay_and_told_what_is_left_then() {
    let dir = tempfile::tempdir().unwrap();
    let delay = Duration::from_millis(400);
    let (guard, log) = stand_in_after(dir.path(), delay);
    let told = Instant::now();
    guard.watch(&[41, 42]);
    guard.watch(&[43]);
    guard.forget(42);
    assert_eq!(
        guard.pid(),
        None,
        "the guard was started with the first worker"
    );
    while guard.pid().is_none() {
        assert!(
            told.elapsed() < Duration::from_secs(20),
            "the guard never started"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        told.elapsed() >= delay,
        "the guard was started before its delay"
    );
    log_is(&log, "+41\n+43\n");
    // From here on a worker is told as it starts.
    guard.watch(&[44]);
    log_is(&log, "+41\n+43\n+44\n");
    guard.finish();
}

/// A process that has stopped its workers by the time the delay is over starts no guard
/// then. Its next worker brings one, at once.
#[test]
fn no_guard_is_started_for_nothing_and_the_next_worker_brings_it() {
    let dir = tempfile::tempdir().unwrap();
    let delay = Duration::from_millis(200);
    let (guard, log) = stand_in_after(dir.path(), delay);
    guard.watch(&[41]);
    guard.forget(41);
    std::thread::sleep(delay * 3);
    assert_eq!(
        guard.pid(),
        None,
        "a guard was started with nothing to stop"
    );
    guard.watch(&[42]);
    assert!(
        guard.pid().is_some(),
        "a worker after the delay did not bring the guard"
    );
    log_is(&log, "+42\n");
    guard.finish();
}

/// A process that exits within the delay starts no guard, after it has finished either.
#[test]
fn a_process_that_is_over_within_the_delay_starts_no_guard() {
    let dir = tempfile::tempdir().unwrap();
    let delay = Duration::from_millis(200);
    let (guard, log) = stand_in_after(dir.path(), delay);
    guard.watch(&[41]);
    guard.finish();
    std::thread::sleep(delay * 3);
    assert_eq!(guard.pid(), None);
    assert!(
        !log.exists(),
        "a guard was started after the process had finished"
    );
}

/// Under a runtime the wait for the delay is one of its timers, not a thread.
#[tokio::test]
async fn under_a_runtime_the_guard_is_started_by_a_timer() {
    let dir = tempfile::tempdir().unwrap();
    let delay = Duration::from_millis(300);
    let (guard, log) = stand_in_after(dir.path(), delay);
    let told = Instant::now();
    guard.watch(&[41]);
    guard.watch(&[42]);
    assert_eq!(
        guard.pid(),
        None,
        "the guard was started with the first worker"
    );
    while guard.pid().is_none() {
        assert!(
            told.elapsed() < Duration::from_secs(20),
            "the guard never started"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        told.elapsed() >= delay,
        "the guard was started before its delay"
    );
    let read = log.clone();
    tokio::task::spawn_blocking(move || log_is(&read, "+41\n+42\n"))
        .await
        .unwrap();
    guard.finish();
}
