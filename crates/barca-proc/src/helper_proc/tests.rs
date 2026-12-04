use super::*;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

/// Resolve options from TOML in an isolated process, then check what Python actually sees
/// through both async helpers and std workers. The parent environment cannot accidentally
/// supply the options, and config tests mutating environment variables cannot race this.
#[tokio::test]
async fn toml_storage_options_reach_python_helpers_and_workers() {
    const PROBE: &str = barca_model::test_hooks::HELPER_OPTIONS_PROBE;
    if std::env::var_os(PROBE).is_none() {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "helper_proc::tests::toml_storage_options_reach_python_helpers_and_workers",
                "--nocapture",
            ])
            .env(PROBE, "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for variable in [
            "BARCA_ENV",
            "BARCA_REMOTE_URI",
            "BARCA_ARTIFACT_URI",
            "BARCA_STATE_URI",
            "BARCA_STATE",
            "BARCA_PUSH_RETRIES",
            "BARCA_STORAGE_OPTIONS",
            "BARCA_TRANSFER_CONCURRENCY",
            "BARCA_TRANSFER_TIMEOUT",
        ] {
            child.env_remove(variable);
        }
        let output = spawn_std(&mut child).unwrap().wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "isolated configuration probe failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("helper options probe passed"),
            "isolated test did not run: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("barca.toml"),
        "[remote.storage_options.s3]\nendpoint_url = \"https://storage.invalid\"\nanon = false\n",
    )
    .unwrap();
    std::fs::write(
        directory.path().join("options_probe.py"),
        "import os\nprint(os.environ['BARCA_STORAGE_OPTIONS'])\n",
    )
    .unwrap();
    let config = barca_model::config::resolve_in(None, directory.path()).unwrap();
    let expected =
        serde_json::json!({"s3": {"endpoint_url": "https://storage.invalid", "anon": false}});
    let options = config.storage_options_json.as_deref();
    let mut helper = python_module(std::path::Path::new("python3"), "options_probe", options);
    helper
        .current_dir(directory.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let helper_output = spawn(&mut helper)
        .unwrap()
        .wait_with_output()
        .await
        .unwrap();
    assert!(
        helper_output.status.success(),
        "{}",
        String::from_utf8_lossy(&helper_output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&helper_output.stdout).unwrap(),
        expected
    );
    let mut worker = python_module_std(std::path::Path::new("python3"), "options_probe", options);
    worker
        .current_dir(directory.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let worker_output = spawn_std(&mut worker).unwrap().wait_with_output().unwrap();
    assert!(
        worker_output.status.success(),
        "{}",
        String::from_utf8_lossy(&worker_output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&worker_output.stdout).unwrap(),
        expected
    );
    barca_model::outln!("helper options probe passed");
}

/// A shell child that prints its process group, then waits; `term` on SIGTERM.
fn reporter() -> Command {
    let mut cmd = Command::new("sh");
    cmd.args([
        "-c",
        "trap 'echo term; exit 0' TERM; ps -o pgid= -p $$; \
             while :; do sleep 0.05; done",
    ])
    .stdout(Stdio::piped())
    .kill_on_drop(true);
    cmd
}

fn own_group() -> i64 {
    // SAFETY: plain syscall.
    i64::from(unsafe { libc::getpgrp() })
}

#[tokio::test]
async fn a_shielded_helper_is_outside_the_terminals_job_and_stops_on_sigterm() {
    let mut cmd = reporter();
    shield_from_ctrl_c(&mut cmd);
    let mut child = spawn(&mut cmd).unwrap();
    let pid = i64::from(child.id().unwrap());
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    out.read_line(&mut line).await.unwrap();
    let group: i64 = line.trim().parse().unwrap();
    // A group of its own: a Ctrl-C sent to this process's group does not include it.
    assert_eq!(group, pid);
    assert_ne!(group, own_group());

    stop(&mut child).await;
    let mut rest = String::new();
    out.read_to_string(&mut rest).await.unwrap();
    assert_eq!(
        rest.trim(),
        "term",
        "stopped by SIGTERM, with its handler run"
    );
    assert!(child.wait().await.unwrap().success());
}

#[tokio::test]
async fn an_unshielded_child_shares_the_coordinators_group() {
    // The control: without the shield the child is in the group Ctrl-C is sent to.
    let mut child = spawn(&mut reporter()).unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    out.read_line(&mut line).await.unwrap();
    assert_eq!(line.trim().parse::<i64>().unwrap(), own_group());
    stop(&mut child).await;
}

/// A worker starts in a process group of its own and is told the coordinator's. Nothing
/// here depends on how this test process was started (its SIGINT disposition, whether it
/// leads its group): the child reports both facts itself.
#[cfg(unix)]
#[test]
fn a_worker_starts_outside_the_job_and_knows_which_job_to_join() {
    let mut cmd = std::process::Command::new("sh");
    cmd.args(["-c", "echo $$ $(ps -o pgid= -p $$) $BARCA_JOB_PGID"]);
    start_outside_the_job(&mut cmd);
    let out = output_std(&mut cmd).unwrap();
    let fields: Vec<i64> = String::from_utf8(out.stdout)
        .unwrap()
        .split_whitespace()
        .map(|f| f.parse().unwrap())
        .collect();
    let [pid, group, job] = fields[..] else {
        panic!("expected pid, group and job, got {fields:?}");
    };
    assert_eq!(group, pid, "a group of its own");
    assert_eq!(job, own_group(), "told the coordinator's group");
    assert_ne!(group, job);
}

/// A child whose output is read to the end, started while long-lived children are being
/// started on other threads, must not have to wait for them: none of them may inherit its
/// pipe. (Without [`spawn`]'s lock this hangs now and then on macOS; it cannot fail
/// spuriously.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn output_is_read_to_the_end_while_long_lived_siblings_start() {
    let mut waits = Vec::new();
    let mut siblings = Vec::new();
    for _ in 0..200 {
        siblings.push(tokio::spawn(async {
            let mut cmd = Command::new("sh");
            cmd.args(["-c", "sleep 60"]).kill_on_drop(true);
            shield_from_ctrl_c(&mut cmd);
            give_lifeline(&mut cmd);
            spawn(&mut cmd).unwrap()
        }));
        waits.push(tokio::spawn(async {
            let mut cmd = Command::new("sh");
            cmd.args(["-c", "echo done"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            let child = spawn(&mut cmd).unwrap();
            tokio::time::timeout(Duration::from_secs(30), child.wait_with_output()).await
        }));
    }
    for wait in waits {
        let out = wait
            .await
            .unwrap()
            .expect("output never ended: a sibling holds the pipe");
        assert_eq!(out.unwrap().stdout, b"done\n");
    }
    for sibling in siblings {
        let _ = sibling.await.unwrap().kill().await;
    }
}

/// Calls that start a child process without [`spawn`]'s lock, in the Rust sources under
/// `dir`: `(file, line number, line)`.
///
/// `.spawn()` with no argument is `Command::spawn` (a thread or a task is spawned with
/// one) and is found in any file. `.output()` and `.status()` are looked for only in a
/// file that builds a `Command` or names `process::Command`, since HTTP responses have a
/// `.status()` too.
///
/// What this cannot see: `.output()` or `.status()` on a `Command` in a file that names
/// the type only through a re-export or an alias defined in another file (`use
/// barca_model::Cmd`). A text scan does not resolve types; such a file must not be written.
fn unlocked_spawns(dir: &std::path::Path, found: &mut Vec<(String, usize, String)>) {
    let spawn = [".spawn", "()"].concat();
    let waits = [[".output", "()"].concat(), [".status", "()"].concat()];
    let builds_a_command = ["Command", "::new"].concat();
    let names_the_type = ["process::", "Command"].concat();
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            unlocked_spawns(&path, found);
            continue;
        }
        if path.extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let this_module = path.ends_with("barca-proc/src/helper_proc.rs")
            || path.ends_with("barca-model/src/spawn_lock.rs");
        // `process::Command` as well as `Command::new`: a file that imports the type under
        // another name, or is handed a `Command` built elsewhere, still names the type.
        let has_command = text.contains(&builds_a_command) || text.contains(&names_the_type);
        for (i, line) in text.lines().enumerate() {
            let code = line.split("//").next().unwrap_or("");
            let starts_one = code.contains(&spawn)
                || (has_command && waits.iter().any(|w| code.contains(w.as_str())));
            // The two calls this module exists to make.
            let the_locked_call = this_module && code.trim() == format!("cmd{spawn}");
            if starts_one && !the_locked_call {
                found.push((path.display().to_string(), i + 1, line.trim().to_string()));
            }
        }
    }
}

/// Every child process, in tests too, is started through [`spawn`], [`spawn_std`] or
/// [`output_std`]. One started any other way can inherit a pipe made for a child that is
/// being started on another thread at that instant and hold it open for as long as it
/// lives: the hang these functions prevent, and what made
/// `output_is_read_to_the_end_while_long_lived_siblings_start` time out once in a full
/// test run (#293).
#[test]
fn every_child_process_is_started_through_this_module() {
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut found = Vec::new();
    for krate in std::fs::read_dir(&crates).unwrap() {
        let krate = krate.unwrap().path();
        for sub in ["src", "tests"] {
            if krate.join(sub).is_dir() {
                unlocked_spawns(&krate.join(sub), &mut found);
            }
        }
    }
    let listed: Vec<String> = found
        .iter()
        .map(|(file, line, text)| format!("{file}:{line}: {text}"))
        .collect();
    assert!(
        found.is_empty(),
        "child processes started without helper_proc's lock (use helper_proc::spawn, \
             spawn_std or output_std):\n{}",
        listed.join("\n")
    );
}

/// The scan finds what it is meant to find, and nothing in a file without a `Command`.
#[test]
fn the_scan_for_unlocked_spawns_finds_each_kind() {
    let dir = tempfile::tempdir().unwrap();
    let call = |name: &str| format!("    let _ = cmd{name}{};\n", "()");
    std::fs::write(
        dir.path().join("a.rs"),
        format!(
            "fn f() {{\n    let mut cmd = std::process::Command{}(\"true\");\n{}{}{}}}\n",
            "::new",
            call(".spawn"),
            call(".output"),
            call(".status"),
        ),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("b.rs"),
        format!(
            "fn g(resp: Response) {{\n{}    tokio::spawn(async {{}});\n}}\n",
            call(".status").replace("cmd", "resp")
        ),
    )
    .unwrap();
    // The type imported under another name, and a command built elsewhere and passed in.
    std::fs::write(
        dir.path().join("c.rs"),
        format!(
            "use std::process::{} as Cmd;\nfn h(cmd: &mut Cmd) {{\n{}}}\n",
            "Command",
            call(".status"),
        ),
    )
    .unwrap();
    let mut found = Vec::new();
    unlocked_spawns(dir.path(), &mut found);
    let hits: Vec<(&str, usize)> = found
        .iter()
        .map(|(file, line, _)| (&file[file.len() - 4..], *line))
        .collect();
    assert_eq!(
        hits,
        [("a.rs", 3), ("a.rs", 4), ("a.rs", 5), ("c.rs", 3)],
        "{found:?}"
    );
}

#[tokio::test]
async fn a_helper_that_ignores_sigterm_is_killed_after_the_grace() {
    let mut cmd = Command::new("sh");
    cmd.args([
        "-c",
        "trap '' TERM; echo ready; while :; do sleep 0.05; done",
    ])
    .stdout(Stdio::piped())
    .kill_on_drop(true);
    let mut child = spawn(&mut cmd).unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    out.read_line(&mut line).await.unwrap();
    assert_eq!(line.trim(), "ready");
    stop(&mut child).await;
    assert!(!child.wait().await.unwrap().success());
}
