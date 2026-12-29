use super::*;
use crate::input::refresh_words_error;
use clap::Parser;

fn request(line: &str, side: Side) -> Result<Request, CliError> {
    let argv: Vec<String> = line.split_whitespace().map(String::from).collect();
    let cli = Cli::try_parse_from(&argv).unwrap_or_else(|e| panic!("{line}: {e}"));
    Request::of(cli, side)
}

fn usage(line: &str, side: Side) -> String {
    let Err(err) = request(line, side) else {
        panic!("{line} ({side:?}) is not a usage error");
    };
    assert_eq!(err.kind, ErrorKind::Usage, "{line}");
    err.render(false)
}

/// The one difference between the sides: the files. Here they are `.py` files and `get`,
/// `run` and `status` need one; a server takes a directory, or none.
#[test]
fn files_are_checked_for_the_side_they_go_to() {
    for command in ["get", "status"] {
        let none = usage(&format!("barca {command} total"), Side::Here);
        assert!(none.contains("no .py files provided"), "{none}");
        assert!(request(&format!("barca {command} total"), Side::Server).is_ok());
        assert!(request(&format!("barca {command} total sub/"), Side::Server).is_ok());
        let dir = usage(&format!("barca {command} total sub/"), Side::Here);
        assert!(dir.contains("'sub/' is not a .py file"), "{dir}");
        // Neither side takes a file that is not Python.
        for side in [Side::Here, Side::Server] {
            let bad = usage(&format!("barca {command} total p.py notes.txt"), side);
            assert!(bad.contains("'notes.txt' is not a .py file"), "{bad}");
        }
    }
    // A target after the files is taken for a file: the error says to name it first.
    for command in ["get", "run"] {
        let late = usage(&format!("barca {command} total p.py extra"), Side::Here);
        assert!(late.contains("'extra' is not a .py file"), "{late}");
        assert!(
            late.contains(&format!(
                "name the targets before the files: barca {command} <target> extra <files>"
            )),
            "{late}"
        );
    }
    let none = usage("barca get", Side::Here);
    assert!(none.contains("error: no files provided"), "{none}");
    let none = usage("barca run deploy", Side::Here);
    assert!(none.contains("no .py files provided"), "{none}");
    assert!(request("barca run deploy", Side::Server).is_ok());
    // The commands that leave their files to `barca_service` here still check them for a server.
    for line in [
        "barca list notes.txt",
        "barca stats total notes.txt",
        "barca sql select notes.txt",
        "barca pin total notes.txt --previous",
        "barca unpin total notes.txt",
    ] {
        assert!(request(line, Side::Here).is_ok(), "{line}");
        let bad = usage(line, Side::Server);
        assert!(bad.contains("'notes.txt' is not a .py file"), "{bad}");
    }
}

/// `--sinks` is kept as typed wherever the command runs: a run here applies it, and a run
/// on a server compares it with the mode the server reports and is refused when they differ
/// (`client::runs::sinks_agree`, #1389; `python/tests/test_sinks_mode.py` runs both).
#[test]
fn sinks_is_kept_for_a_run_here_and_for_the_check_against_a_server() {
    for command in ["get", "run"] {
        for value in ["off", "local:out", "declared"] {
            let line = format!("barca {command} total p.py --sinks {value}");
            for side in [Side::Here, Side::Server] {
                let (Request::Get { run, .. } | Request::Run { run, .. }) =
                    request(&line, side).unwrap()
                else {
                    panic!("{line}");
                };
                assert_eq!(run.sinks.as_deref(), Some(value));
            }
        }
    }
    // It does not go with a read that runs nothing.
    let argv = [
        "barca",
        "get",
        "total",
        "p.py",
        "--cached-only",
        "--sinks",
        "off",
    ];
    assert!(Cli::try_parse_from(argv).is_err());
}

/// `--poll-sensors` runs the sensors on this machine: a server's dry run starts nothing, so
/// the flag is refused there instead of ignored, and it is a dry run's flag only.
#[test]
fn poll_sensors_is_a_dry_run_on_this_machine() {
    for command in ["get", "run"] {
        let line = format!("barca {command} total p.py --dry-run --poll-sensors");
        let (Ok(Request::Get { run, .. }) | Ok(Request::Run { run, .. })) =
            request(&line, Side::Here)
        else {
            panic!("{line}");
        };
        assert!(run.dry_run && run.poll_sensors);
        let refused = usage(&line, Side::Server);
        assert!(refused.contains("--poll-sensors evaluates the sensors on this machine"));
        assert!(refused.contains("observed_at"), "{refused}");
        let argv = ["barca", command, "total", "p.py", "--poll-sensors"];
        let alone = Cli::try_parse_from(argv).err().expect("needs --dry-run");
        assert!(alone.to_string().contains("--dry-run"), "{alone}");
    }
}

/// What a server refuses, and this machine takes.
#[test]
fn two_flags_are_refused_for_a_server() {
    let url = usage("barca get total p.py -o url", Side::Server);
    assert!(
        url.contains("-o url cannot be used on a server yet"),
        "{url}"
    );
    let Ok(Request::Get { mode, .. }) = request("barca get total p.py -o url", Side::Here) else {
        panic!("get -o url is a request here");
    };
    assert_eq!(
        mode.url_expires,
        Some(crate::input::DEFAULT_URL_EXPIRES_SECS)
    );

    let reconcile = usage("barca history --reconcile r1", Side::Server);
    assert!(
        reconcile.contains("--reconcile records a run on this machine's history"),
        "{reconcile}"
    );
    let Ok(Request::History(history)) = request("barca history --reconcile r1", Side::Here) else {
        panic!("history --reconcile is a request here");
    };
    assert!(matches!(
        history.view,
        HistoryView::Runs { reconcile: Some(run), .. } if run == "r1"
    ));
}

/// Everything else is one check, with one text, for both sides.
#[test]
fn the_other_usage_errors_are_the_same_on_both_sides() {
    for line in [
        "barca run p.py",
        "barca get a,,b p.py",
        "barca get total p.py --partition",
        "barca get total p.py --expires 1h",
        "barca get total p.py -o json --json",
        "barca get total p.py --fields id --pretty",
        "barca run deploy p.py --fields id -o value",
        "barca status p.py --keys",
        "barca status a,b p.py --grid",
        "barca status p.py --state nonsense",
        "barca status total p.py --keys --sort nonsense",
        "barca list p.py --fields id --pretty",
        "barca stats total p.py --fields status --pretty",
        "barca history --since nonsense",
        "barca history --fields status --pretty",
        "barca pin --previous",
        "barca pin total",
    ] {
        let argv: Vec<String> = line.split_whitespace().map(String::from).collect();
        // A line clap itself refuses is not this module's to check.
        if Cli::try_parse_from(&argv).is_err() {
            continue;
        }
        assert_eq!(usage(line, Side::Here), usage(line, Side::Server), "{line}");
    }
}

#[test]
fn status_picks_one_view() {
    let view = |line: &str| match request(line, Side::Here) {
        Ok(Request::Status(status)) => status.view,
        _ => panic!("{line} is a status request"),
    };
    assert!(matches!(
        view("barca status total p.py --keys --limit 5"),
        StatusView::Keys { target, view: KeysView::Keys(_), limit: Some(5) } if target == "total"
    ));
    assert!(matches!(
        view("barca status total p.py --key day=1 --sample 3"),
        StatusView::Keys {
            view: KeysView::Key { sample: 3, .. },
            ..
        }
    ));
    assert!(matches!(
        view("barca status p.py --rollup --now"),
        StatusView::Rollup { now: true }
    ));
    assert!(matches!(
        view("barca status p.py --problems --all --sample 2"),
        StatusView::Nodes { limit: None, sample: 2, filter, .. } if filter.problems
    ));
}

#[test]
fn cached_reads_have_tiers_and_reject_execution_options() {
    for side in [Side::Here, Side::Server] {
        let Request::Get { mode, .. } = request("barca get a p.py --cached-only", side).unwrap()
        else {
            panic!("get")
        };
        assert_eq!(mode.cached_only, Some(barca_service::cached::Tier::Store));
        let Request::Get { mode, .. } =
            request("barca get a p.py --cached-only=local", side).unwrap()
        else {
            panic!("get")
        };
        assert_eq!(mode.cached_only, Some(barca_service::cached::Tier::Local));
        assert!(usage("barca get a p.py --cached-only=local -o url", side).contains("cannot sign"));
    }
    for flag in [
        "--refresh=a",
        "--refresh-all",
        "--dry-run",
        "--batch=all",
        "--queue=last",
        "--allow-paused",
        "--no-cascade",
    ] {
        assert!(
            Cli::try_parse_from(["barca", "get", "a", "p.py", "--cached-only", flag]).is_err(),
            "{flag}"
        );
    }
}

/// `--queue first` (#1434) is a place in a server's run queue, as `last` is: sent to a
/// server, a usage error on this machine.
#[test]
fn queue_first_goes_to_a_server_and_is_a_usage_error_here() {
    use barca_service::outcome::QueuePlace;
    for (line, place) in [
        ("barca get a --queue first", QueuePlace::First),
        ("barca run a --queue=first", QueuePlace::First),
        ("barca get a --queue last", QueuePlace::Last),
        ("barca get a --queue next", QueuePlace::Next),
        ("barca get a", QueuePlace::Next),
    ] {
        let (Ok(Request::Get { run, .. }) | Ok(Request::Run { run, .. })) =
            request(line, Side::Server)
        else {
            panic!("{line}")
        };
        assert_eq!(run.queue, place, "{line}");
    }
    for line in [
        "barca get a p.py --queue first",
        "barca run a p.py --queue first",
    ] {
        let err = usage(line, Side::Here);
        assert!(err.contains("--queue places a run"), "{err}");
    }
    assert!(Cli::try_parse_from(["barca", "get", "a", "--queue", "front"]).is_err());
}

/// The targets and files of a `get`/`run` request.
fn targets_files(line: &str) -> (Vec<String>, Vec<PathBuf>) {
    match request(line, Side::Here).unwrap_or_else(|e| panic!("{line}: {}", e.render(false))) {
        Request::Get { run, .. } | Request::Run { run, .. } => (run.targets, run.files),
        _ => panic!("{line} is not a get or run"),
    }
}

/// `get` and `run` take several targets separated by spaces or commas (#1160): the words
/// before the files are targets, the rest are files; both forms give the same request.
#[test]
fn several_targets_by_spaces_or_commas() {
    for command in ["get", "run"] {
        let commas = targets_files(&format!("barca {command} a,b p.py q.py"));
        let spaces = targets_files(&format!("barca {command} a b p.py q.py"));
        assert_eq!(commas, spaces, "{command}");
        assert_eq!(spaces.0, ["a", "b"]);
        assert_eq!(spaces.1, [PathBuf::from("p.py"), PathBuf::from("q.py")]);
        let mixed = targets_files(&format!("barca {command} a,b c a p.py"));
        assert_eq!(mixed.0, ["a", "b", "c"], "a mix, repeats dropped");
        assert_eq!(mixed.1, [PathBuf::from("p.py")]);
        // No file after the targets: nothing to plan here (discovery fills the files in a
        // project before this check).
        let none = usage(&format!("barca {command} a b"), Side::Here);
        assert!(none.contains("no .py files provided"), "{none}");
        // A server takes the targets without files.
        assert!(request(&format!("barca {command} a b"), Side::Server).is_ok());
    }
    // `status` keeps one target argument.
    let status = usage("barca status a b p.py", Side::Here);
    assert!(status.contains("'b' is not a .py file"), "{status}");
}

/// `--refresh a b` stays a usage error: the second word is not taken as a target.
#[test]
fn refresh_words_after_the_value_are_an_error() {
    let raw = |line: &str| -> Vec<String> { line.split_whitespace().map(String::from).collect() };
    let args = |v: &[&str]| -> Vec<String> { v.iter().map(|s| s.to_string()).collect() };
    let err = refresh_words_error(
        "get",
        &args(&["total", "b", "p.py"]),
        &raw("get total --refresh a b p.py"),
    )
    .expect("an error");
    assert!(err.contains("'b' follows --refresh a"), "{err}");
    assert!(
        err.contains("join them with commas: --refresh a,b"),
        "{err}"
    );
    assert!(
        refresh_words_error(
            "run",
            &args(&["b", "c", "p.py"]),
            &raw("run --refresh=a b c p.py")
        )
        .is_some()
    );
    // The targets before the flag, or one target after it, are what they say.
    for (args_, line) in [
        (&["total", "b", "p.py"][..], "get total b p.py --refresh a"),
        (&["total", "b", "p.py"][..], "get total b --refresh a p.py"),
        (&["total", "p.py"][..], "get --refresh a total p.py"),
    ] {
        assert!(
            refresh_words_error("get", &args(args_), &raw(line)).is_none(),
            "{line}"
        );
    }
}

/// `--with-upstream` is the same request for a server as for this machine (#1390): the
/// selection carries it, and with no target it is a usage error on both sides.
#[test]
fn with_upstream_goes_to_either_side_and_needs_a_target() {
    for side in [Side::Here, Side::Server] {
        for command in ["get", "run"] {
            let line = format!("barca {command} share p.py --partition k=a --with-upstream");
            let (Ok(Request::Get { run, .. }) | Ok(Request::Run { run, .. })) =
                request(&line, side)
            else {
                panic!("{line} ({side:?})");
            };
            assert!(run.selection.is_some_and(|s| s.with_upstream), "{line}");
            let line = format!("barca {command} share p.py --partition k=a");
            let (Ok(Request::Get { run, .. }) | Ok(Request::Run { run, .. })) =
                request(&line, side)
            else {
                panic!("{line} ({side:?})");
            };
            assert!(run.selection.is_some_and(|s| !s.with_upstream), "{line}");
        }
        let none = usage("barca get p.py --partition k=a --with-upstream", side);
        assert!(none.contains("--with-upstream needs a target"), "{none}");
    }
}
