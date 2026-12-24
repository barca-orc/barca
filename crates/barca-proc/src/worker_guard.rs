//! The worker guard: what stops a coordinator's workers when the coordinator is killed (#1352).
//!
//! A coordinator that is killed outright (`kill -9`, the OOM killer, a supervisor's grace
//! period running out) stops nobody. Its workers would go on with their steps, and a worker
//! frozen with SIGSTOP while its `parallel()` branches run would stay frozen. Nothing inside a
//! worker can be relied on to notice: a frozen process runs no thread, and a thread cannot
//! interrupt a step that holds the interpreter.
//!
//! So the coordinator has one guard, a child process of its own: this same binary, started as
//! `barca __worker-guard` ([`answer`]) with a pipe as stdin whose write end only the
//! coordinator holds. The coordinator tells it the process group of each worker it starts and
//! tells it to forget a group before it reaps that group's leader ([`Guard`]). When the pipe
//! ends, the guard stops every group it was told and not told to forget, the way the
//! coordinator's own stop does (SIGCONT, SIGTERM, SIGKILL after [`GRACE`]), and exits.
//!
//! The pipe ends when the coordinator is gone, however it went, and when the coordinator
//! closes it at its own exit ([`Guard::finish`]): by then it has stopped its workers and the
//! guard has nothing left to stop. The coordinator waits for the guard there, so no guard
//! outlives a coordinator that exits by itself, as a process or as a zombie.
//!
//! # When the guard is started
//!
//! Starting a process is not free: a run with a guard used 1.6 ms more CPU on Linux and
//! 8.8 ms more on macOS than one without, which a run of one trivial step would pay in full
//! (started with the first worker it cost that run 2.8 ms on macOS, where this binary loads
//! system frameworks before `main`). So the
//! guard is started [`START_DELAY`] after the process started its first worker, by a timer
//! of the runtime its pool runs on, and a command that is over before then starts none. A worker
//! started after that time brings the guard with it if there is none, after the worker is
//! started, never before: a worker has an interpreter to start meanwhile. What this costs is
//! stated with the constant.
//!
//! "Gone" is when the kernel has closed the coordinator's descriptors, which it does once the
//! last thread of the process has ended. A thread that is inside a system call that cannot
//! be interrupted ends when the call returns: a coordinator killed while its recorder thread
//! was in `fsync` kept the pipe open for up to 3.6 s (6 of 180 kills, on Docker Desktop's
//! disk).
//!
//! # What crosses the pipe
//!
//! Lines, coordinator to guard: `+<pgid>` (stop this group when I am gone) and `-<pgid>`
//! (forget it). Nothing comes back. A line is written in one `write` and is far shorter than
//! `PIPE_BUF`, so the guard never sees half of one; it ignores what it cannot read as one.
//!
//! # Why a group id is never somebody else's
//!
//! A worker leads a process group of its own (`helper_proc::start_outside_the_job`), so the
//! group's id is the worker's pid, and a pid is not given to another process while the worker
//! is alive or is a zombie its parent has not reaped. The coordinator writes `-<pgid>` before
//! every call that can reap a worker, and the guard reads every line written before the pipe
//! ended, so it holds no id whose leader the coordinator has reaped. Within its grace it
//! drops a group as soon as the group is empty.
//!
//! One hole is left, and it needs the system to hand a pid out again within the time the
//! guard takes to act: a leader that had exited and was waiting to be reaped when the
//! coordinator was killed is reaped by `init` instead.
//!
//! A worker started in the instant before the coordinator is killed, which the guard was not
//! told yet, has run no step: it finds no coordinator at the socket and exits.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::io::Write;
use std::os::fd::{AsRawFd, RawFd};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// The first argument that makes the binary a guard. Not a command: `main` answers it before
/// it reads its arguments as a command line, so it is in no help text and no contract.
pub const ARG: &str = "__worker-guard";

/// How long a group gets between SIGTERM and SIGKILL, as at a normal shutdown (`stop_workers`
/// in `crates/barca-engine/src/runtime/python.rs`).
pub const GRACE: Duration = Duration::from_millis(200);

/// How long after its first worker a process starts its guard. A coordinator that is killed
/// within this time of starting its first worker leaves its workers as it did before there
/// was a guard: a worker finishes the step it is executing and then exits. A server pays this
/// once in its life, not per run.
pub const START_DELAY: Duration = Duration::from_millis(500);

/// Whether this program answers [`ARG`]: only then can it start itself as its guard.
static ANSWERS: AtomicBool = AtomicBool::new(false);

/// Called first in `main`. A process started as the guard runs as the guard and never
/// returns; any other learns that its own program can be started as one.
pub fn answer() {
    if std::env::args_os().nth(1).is_some_and(|arg| arg == ARG) {
        guard_main()
    }
    ANSWERS.store(true, Ordering::Relaxed);
}

/// Stop and reap this process's guard. Called where the process exits, after it has stopped
/// its workers.
pub fn finish() {
    if let Some(guard) = OF_PROCESS.get() {
        guard.finish();
    }
}

// ─── The guard's side ─────────────────────────────────────────────────────────

fn guard_main() -> ! {
    // SAFETY: plain syscalls, in a process that has one thread and has opened nothing.
    unsafe {
        // Nothing but the end of the pipe ends the guard: it is in a group of its own, so the
        // terminal's signals do not reach it, and a signal somebody sends it must not leave
        // the workers without it.
        for signal in [libc::SIGINT, libc::SIGHUP, libc::SIGTERM, libc::SIGQUIT] {
            libc::signal(signal, libc::SIG_IGN);
        }
        // Hold nothing of the coordinator's: not a directory, not a descriptor that was
        // handed down to it without close-on-exec.
        libc::chdir(c"/".as_ptr());
    }
    let inherited: Vec<RawFd> = std::fs::read_dir("/dev/fd")
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse().ok())
                .filter(|fd| *fd > 2)
                .collect()
        })
        .unwrap_or_default();
    for fd in inherited {
        // SAFETY: nothing in this process uses a descriptor above its three streams.
        unsafe {
            libc::close(fd);
        }
    }
    let told = read_told(0);
    stop_groups(told, GRACE);
    // SAFETY: plain syscall. No destructor matters here.
    unsafe { libc::_exit(0) }
}

/// Read the coordinator's lines from `fd` to its end. Returns the groups told and not
/// forgotten.
fn read_told(fd: RawFd) -> BTreeSet<libc::pid_t> {
    // SAFETY: plain syscall.
    let own_group = unsafe { libc::getpgrp() };
    let mut told = BTreeSet::new();
    let mut line: Vec<u8> = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        // SAFETY: `buf` is valid for its length.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        if n <= 0 {
            return told; // the end of the pipe (an error reads as one: nobody is left to ask)
        }
        for &byte in &buf[..n as usize] {
            if byte != b'\n' {
                line.push(byte);
                continue;
            }
            if let Some((add, group)) = parse(&line)
                && group != own_group
            {
                if add {
                    told.insert(group);
                } else {
                    told.remove(&group);
                }
            }
            line.clear();
        }
    }
}

/// `+<pgid>` or `-<pgid>`. Only an id a worker can have: never 0 (the caller's own group) or
/// 1 (`kill(-1)` is every process).
fn parse(line: &[u8]) -> Option<(bool, libc::pid_t)> {
    let (sign, digits) = line.split_first()?;
    let add = match sign {
        b'+' => true,
        b'-' => false,
        _ => return None,
    };
    let group: libc::pid_t = std::str::from_utf8(digits).ok()?.parse().ok()?;
    (group > 1).then_some((add, group))
}

/// Stop `groups` as the coordinator's own stop does: SIGCONT (a worker frozen for
/// `parallel()` acts on nothing else), SIGTERM, and SIGKILL after `grace` for a group that
/// still has a member. A group found empty is dropped at once: its id is free to be somebody
/// else's from then on.
fn stop_groups(mut groups: BTreeSet<libc::pid_t>, grace: Duration) {
    let signal = |group: libc::pid_t, signal: libc::c_int| {
        // SAFETY: plain syscall; `group` is above 1, so this names one process group.
        unsafe { libc::kill(-group, signal) == 0 }
    };
    for &group in &groups {
        signal(group, libc::SIGCONT);
        signal(group, libc::SIGTERM);
    }
    let deadline = Instant::now() + grace;
    loop {
        groups.retain(|&group| signal(group, 0));
        if groups.is_empty() || Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    for group in groups {
        signal(group, libc::SIGKILL);
    }
}

// ─── The coordinator's side ───────────────────────────────────────────────────

/// What a guard is started as.
struct Program {
    path: PathBuf,
    args: Vec<OsString>,
}

/// The coordinator's handle on its guard. The guard is started `delay` after the first
/// [`Guard::watch`], so a command that starts no worker, or is over by then, starts no guard.
pub struct Guard {
    program: Option<Program>,
    delay: Duration,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The groups the guard is to stop, kept here too so that a guard started in place of
    /// one that died is told them again.
    told: BTreeSet<u32>,
    running: Option<Running>,
    /// When the first group was told: the guard is started `delay` after it.
    first_told: Option<Instant>,
    /// A start failed: say so once, and do not try again for every worker.
    failed: bool,
    /// [`Guard::finish`] was called: no guard is started from here on.
    finished: bool,
}

struct Running {
    child: Child,
    /// The write end of the guard's stdin. Dropped to end the guard.
    pipe: ChildStdin,
}

static OF_PROCESS: OnceLock<Arc<Guard>> = OnceLock::new();

impl Guard {
    /// The guard of this process, shared by every worker pool it runs. It does nothing in a
    /// program that does not [`answer`] (a test binary, a program that embeds the engine):
    /// its workers are stopped by its own shutdown only, as before the guard.
    pub fn of_process() -> Arc<Guard> {
        OF_PROCESS
            .get_or_init(|| {
                let program = ANSWERS.load(Ordering::Relaxed).then(own_program).flatten();
                Arc::new(Guard::new(program, START_DELAY))
            })
            .clone()
    }

    /// A guard that is started as `path args...`, `delay` after it is first told of a group.
    #[doc(hidden)]
    pub fn started_as(path: PathBuf, args: Vec<OsString>, delay: Duration) -> Guard {
        Guard::new(Some(Program { path, args }), delay)
    }

    /// A guard that is never started.
    #[doc(hidden)]
    pub fn none() -> Guard {
        Guard::new(None, Duration::ZERO)
    }

    fn new(program: Option<Program>, delay: Duration) -> Guard {
        Guard {
            program,
            delay,
            state: Mutex::new(State::default()),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Have the guard stop these process groups when this process is gone. Call it after the
    /// workers are started, never before: when this starts the guard, the workers have an
    /// interpreter to start meanwhile.
    pub fn watch(self: &Arc<Self>, groups: &[u32]) {
        if self.program.is_none() {
            return;
        }
        let mut state = self.state();
        let new: Vec<u32> = groups
            .iter()
            .copied()
            .filter(|group| state.told.insert(*group))
            .collect();
        if state.running.is_some() && tell(&mut state, '+', &new) {
            return;
        }
        // No guard yet, or one that is gone (somebody killed it) or takes nothing.
        match state.first_told {
            Some(first) if first.elapsed() >= self.delay => self.start(&mut state),
            // A pool on another runtime than the one that is waiting: wait on this one too.
            Some(first) => {
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    self.start_later_on(&runtime, self.delay.saturating_sub(first.elapsed()));
                }
            }
            None if self.delay.is_zero() => {
                state.first_told = Some(Instant::now());
                self.start(&mut state);
            }
            None => {
                state.first_told = Some(Instant::now());
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    self.start_later_on(&runtime, self.delay);
                } else if !self.start_later_on_a_thread() {
                    self.start(&mut state);
                }
            }
        }
    }

    /// Start the guard after `wait`, if there is something for it to stop then: with nothing
    /// left, the next worker brings it. A timer of the runtime the pool runs on, which costs
    /// a run that is over before then nothing; the start itself is off the runtime's threads.
    fn start_later_on(self: &Arc<Self>, runtime: &tokio::runtime::Handle, wait: Duration) {
        let guard = self.clone();
        runtime.spawn(async move {
            tokio::time::sleep(wait).await;
            let _ = tokio::task::spawn_blocking(move || guard.start_if_needed()).await;
        });
    }

    /// [`Guard::start_later_on`] where there is no runtime. `false` when no thread could be
    /// started.
    fn start_later_on_a_thread(self: &Arc<Self>) -> bool {
        let guard = self.clone();
        std::thread::Builder::new()
            .name("barca-guard-start".into())
            .spawn(move || {
                std::thread::sleep(guard.delay);
                guard.start_if_needed();
            })
            .is_ok()
    }

    fn start_if_needed(&self) {
        let mut state = self.state();
        if state.running.is_none() && !state.told.is_empty() {
            self.start(&mut state);
        }
    }

    /// Start the guard, in place of one that no longer takes lines if there is one, and tell
    /// it every group that is to be stopped.
    fn start(&self, state: &mut State) {
        discard(state);
        let Some(program) = &self.program else {
            return;
        };
        if state.failed || state.finished {
            return;
        }
        match start(program) {
            Ok(running) => {
                state.running = Some(running);
                let all: Vec<u32> = state.told.iter().copied().collect();
                if !tell(state, '+', &all) {
                    discard(state);
                }
            }
            Err(e) => {
                state.failed = true;
                barca_model::errln!(
                    "[barca] could not start the worker guard ({e}): if this process is killed, its workers are not stopped with it"
                );
            }
        }
    }

    /// Have the guard forget `group`. Call it before anything that can reap the group's
    /// leader: from then on the id can be another process's.
    pub fn forget(&self, group: u32) {
        let mut state = self.state();
        if state.told.remove(&group) && state.running.is_some() && !tell(&mut state, '-', &[group])
        {
            // A guard that cannot be told to forget must not be left to act on what it has.
            discard(&mut state);
        }
    }

    /// End the guard and reap it. With nothing left for it to stop (every worker stopped,
    /// forgotten and reaped) it exits at once; with something left, it stops that first, and
    /// is waited for a little longer than its grace.
    pub fn finish(&self) {
        let mut state = self.state();
        state.finished = true;
        let Some(Running { mut child, pipe }) = state.running.take() else {
            return;
        };
        let clean = state.told.is_empty();
        drop(state);
        drop(pipe);
        // SAFETY: plain syscall on a child of this process that has not been reaped. A guard
        // somebody stopped would otherwise never see the end of its pipe.
        unsafe {
            libc::kill(child.id() as libc::pid_t, libc::SIGCONT);
        }
        if clean {
            let _ = child.wait();
            return;
        }
        let deadline = Instant::now() + GRACE + GRACE;
        while matches!(child.try_wait(), Ok(None)) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The pid of the guard, when one is running.
    #[doc(hidden)]
    pub fn pid(&self) -> Option<u32> {
        self.state().running.as_ref().map(|r| r.child.id())
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.finish();
    }
}

/// This program, to start again as the guard.
fn own_program() -> Option<Program> {
    // Linux names the running program itself, which is still there when its file has been
    // replaced or removed by an upgrade.
    let running = PathBuf::from("/proc/self/exe");
    let path = match std::env::current_exe() {
        Ok(path) if path.exists() => path,
        _ if running.exists() => running,
        other => other.ok()?,
    };
    Some(Program {
        path,
        args: vec![ARG.into()],
    })
}

fn start(program: &Program) -> std::io::Result<Running> {
    use std::os::unix::process::CommandExt;
    let mut cmd = Command::new(&program.path);
    cmd.args(&program.args)
        .arg0("barca")
        .stdin(Stdio::piped())
        // Not this process's streams: a guard that outlives it must not keep them open.
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        // A group of its own: the terminal's Ctrl-C and Ctrl-Z are for the coordinator.
        .process_group(0);
    let mut child = crate::helper_proc::spawn_std(&mut cmd)?;
    let pipe = child.stdin.take().expect("piped stdin");
    // A guard that does not read (somebody stopped it) must not make the coordinator wait
    // for room in the pipe: a line that does not fit is a failed write.
    // SAFETY: plain syscalls on a descriptor this process owns.
    unsafe {
        let flags = libc::fcntl(pipe.as_raw_fd(), libc::F_GETFL);
        libc::fcntl(pipe.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK);
    }
    Ok(Running { child, pipe })
}

/// Write one line per group. `false` when the guard did not take them all.
fn tell(state: &mut State, sign: char, groups: &[u32]) -> bool {
    let Some(running) = &mut state.running else {
        return false;
    };
    groups.iter().all(|group| {
        let line = format!("{sign}{group}\n");
        // One `write` per line: all of it or none.
        matches!(running.pipe.write(line.as_bytes()), Ok(n) if n == line.len())
    })
}

/// Kill and reap a guard that cannot be told anything any more, so that it never acts.
fn discard(state: &mut State) {
    if let Some(Running { mut child, pipe }) = state.running.take() {
        let _ = child.kill();
        drop(pipe);
        let _ = child.wait();
    }
}

#[cfg(test)]
mod tests;
