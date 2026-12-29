use super::*;
use crate::input::*;
use clap::CommandFactory;
use std::path::PathBuf;

/// Subcommands that must carry runnable examples in help or --examples.
const DOCUMENTED: &[&str] = &[
    "get", "run", "plan", "graph", "evaluate", "doctor", "logs", "history", "gc", "stats", "serve",
    "queue", "cancel", "list", "status", "sql", "state", "docs",
];

fn after_help(cmd: &clap::Command) -> String {
    [cmd.get_after_help(), cmd.get_after_long_help()]
        .into_iter()
        .flatten()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn help_is_concise_and_all_examples_remain_discoverable() {
    fn check(path: Vec<String>, cmd: &clap::Command) {
        let mut argv = vec!["barca".to_owned()];
        argv.extend(path.iter().cloned());
        let render = |flag: &str| {
            let mut args = argv.clone();
            args.push(flag.to_owned());
            let err = Cli::command().try_get_matches_from(args).unwrap_err();
            assert_eq!(err.kind(), clap::error::ErrorKind::DisplayHelp);
            assert!(!err.use_stderr());
            err.to_string()
        };
        let short = render("--help");
        assert_eq!(short, render("-h"));
        assert!(
            short.lines().count() <= 80,
            "{} help is too long: {} lines",
            argv.join(" "),
            short.lines().count()
        );
        assert!(
            short.split_whitespace().count() <= 600,
            "{} help exceeds 600 words",
            argv.join(" ")
        );
        assert!(
            short.contains("--examples"),
            "missing examples pointer: {}",
            argv.join(" ")
        );
        if let Some(examples) = cmd.get_after_long_help() {
            let full = render("--examples");
            assert!(
                full.contains(&examples.to_string()),
                "examples missing: {}",
                argv.join(" ")
            );
            for line in command_lines(&examples.to_string(), false) {
                assert_parses(&line, "--examples");
            }
        }
        for sub in cmd.get_subcommands().filter(|s| s.get_name() != "help") {
            let mut next = path.clone();
            next.push(sub.get_name().to_owned());
            check(next, sub);
        }
    }
    let root = Cli::schema();
    check(vec![], &root);
    let text = root
        .clone()
        .try_get_matches_from(["barca", "--help"])
        .unwrap_err()
        .to_string();
    for sub in root.get_subcommands() {
        assert!(
            text.lines()
                .any(|line| line.split_whitespace().next() == Some(sub.get_name())),
            "root help omits {}",
            sub.get_name()
        );
    }
}

/// `barca ...` command lines found in `text`: indented example lines in help text, or
/// lines inside ```bash fences in a docs topic. Trailing `# comments` and anything after a
/// pipe (`barca ... | jq ...`) are stripped.
fn command_lines(text: &str, only_in_bash_fences: bool) -> Vec<String> {
    let mut out = Vec::new();
    let mut in_bash = false;
    for line in text.lines() {
        let t = line.trim();
        // Environment-prefixed examples exercise the same parser after their assignments.
        let t = if t.starts_with("BARCA_")
            && t.split_whitespace().next().is_some_and(|v| v.contains('='))
        {
            t.split_once(" barca ")
                .map(|(_, args)| args)
                .map(|args| format!("barca {args}"))
        } else {
            None
        }
        .unwrap_or_else(|| t.to_owned());
        let t = t.as_str();
        if only_in_bash_fences {
            if t.starts_with("```") {
                in_bash = t == "```bash";
                continue;
            }
            if !in_bash {
                continue;
            }
        }
        if t.starts_with("barca ") {
            let cmd = t.split(" #").next().unwrap_or(t);
            let cmd = cmd.split(" | ").next().unwrap_or(cmd).trim();
            out.push(cmd.to_string());
        }
    }
    out
}

fn assert_parses(cmd_line: &str, ctx: &str) {
    let argv = cmd_line.split_whitespace();
    match Cli::try_parse_from(argv) {
        Ok(_) => {}
        // `--help` / `--version` "fail" with a display error; that is a valid command.
        Err(e)
            if matches!(
                e.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) => {}
        Err(e) => panic!("{ctx}: `{cmd_line}` does not parse:\n{e}"),
    }
}

#[test]
fn every_documented_subcommand_has_examples_and_a_docs_pointer() {
    let root = Cli::schema();
    for name in DOCUMENTED {
        let sub = root
            .find_subcommand(name)
            .unwrap_or_else(|| panic!("missing subcommand {name}"));
        let help = after_help(sub);
        assert!(
            help.contains("Examples:"),
            "`barca {name} --help` needs an `Examples:` section (after_help)"
        );
        assert!(
            !command_lines(&help, false).is_empty(),
            "`barca {name} --help` examples need at least one `barca ...` line"
        );
    }
}

#[test]
fn top_level_help_points_at_the_manual() {
    let help = after_help(&Cli::command());
    assert!(
        help.contains("barca docs"),
        "top-level --help must mention `barca docs`"
    );
    assert!(
        help.contains("barca docs agents"),
        "top-level --help must point agents at `barca docs agents`"
    );
}

#[test]
fn every_help_example_parses_against_the_real_cli() {
    let root = Cli::schema();
    for name in DOCUMENTED {
        let sub = root.find_subcommand(name).unwrap();
        let help = after_help(sub);
        for line in command_lines(&help, false) {
            assert_parses(&line, &format!("`barca {name} --help` example"));
        }
        // `barca state backups`: each nested command carries its own examples.
        for nested in sub.get_subcommands() {
            let inner = nested.get_name();
            let help = after_help(nested);
            let lines = command_lines(&help, false);
            assert!(
                help.contains("Examples:") && !lines.is_empty(),
                "`barca {name} {inner} --help` needs `barca ...` examples"
            );
            for line in lines {
                assert_parses(&line, &format!("`barca {name} {inner} --help` example"));
            }
        }
    }
    for line in command_lines(&after_help(&root), false) {
        assert_parses(&line, "top-level --help example");
    }
}

#[test]
fn every_docs_topic_command_parses_against_the_real_cli() {
    for t in docs::TOPICS {
        for line in command_lines(t.body, true) {
            assert_parses(&line, &format!("docs topic '{}'", t.name));
        }
    }
}

#[test]
fn docs_pointers_in_help_text_resolve_to_topics() {
    let root = Cli::schema();
    let mut texts = vec![after_help(&root)];
    for name in DOCUMENTED {
        texts.push(after_help(root.find_subcommand(name).unwrap()));
    }
    for text in texts {
        for topic in docs::referenced_topics(&text) {
            assert!(
                docs::find(&topic).is_some(),
                "--help mentions unknown `barca docs {topic}`"
            );
        }
    }
}

#[test]
fn every_flag_and_argument_has_help_text() {
    fn check(cmd: &clap::Command, path: &str) {
        for arg in cmd.get_arguments() {
            if arg.is_hide_set() || matches!(arg.get_id().as_str(), "help" | "version") {
                continue;
            }
            assert!(
                arg.get_help().is_some() || arg.get_long_help().is_some(),
                "`{path}` argument '{}' has no help text — add a doc comment",
                arg.get_id()
            );
        }
        for sub in cmd.get_subcommands() {
            check(sub, &format!("{path} {}", sub.get_name()));
        }
    }
    check(&Cli::schema(), "barca");
}

#[test]
fn every_subcommand_has_a_one_line_description() {
    for sub in Cli::schema().get_subcommands() {
        assert!(
            sub.get_about().is_some(),
            "`barca {}` has no description",
            sub.get_name()
        );
    }
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

#[test]
fn files_before_target_prints_the_corrected_command() {
    let msg = wrong_order_error(
        "run",
        &strings(&["pipeline.py", "validate_foo"]),
        &strings(&["run", "pipeline.py", "validate_foo"]),
    )
    .expect("wrong order must be an error");
    assert_eq!(
        msg,
        "error: the target comes before the files\n\n  barca run validate_foo pipeline.py"
    );
}

#[test]
fn corrected_command_keeps_flags_and_handles_the_shorthand() {
    let msg = wrong_order_error(
        "get",
        &strings(&["a.py", "total", "b.py"]),
        &strings(&["a.py", "total", "b.py", "--env", "dev", "-o", "value"]),
    )
    .unwrap();
    assert!(
        msg.ends_with("\n  barca get total a.py b.py --env dev -o value"),
        "{msg}"
    );
    // The corrected command is the remediation: no `barca list` pointer (#492).
    assert!(!msg.contains("barca list"), "{msg}");
}

#[test]
fn several_non_py_positionals_after_a_file_do_not_guess() {
    let msg = wrong_order_error(
        "run",
        &strings(&["pipeline.py", "report", "mid"]),
        &strings(&["run", "pipeline.py", "report", "mid"]),
    )
    .unwrap();
    assert!(msg.starts_with("error: the target comes before the files"));
    assert!(!msg.contains("barca run report pipeline.py"), "{msg}");
    assert!(msg.contains("Usage: barca run <TARGET>... <FILES>..."));
}

#[test]
fn correct_order_and_files_only_are_not_wrong_order() {
    for args in [
        &["report", "pipeline.py"][..],
        &["pipeline.py"][..],
        &["a.py", "b.py"][..],
        &["report", "pipeline.py", "mid"][..], // a late target: handled by check_py_files
    ] {
        let a = strings(args);
        assert!(wrong_order_error("run", &a, &a).is_none(), "{args:?}");
    }
}

/// The usage error for `argv` as JSON, by the same path `main` takes.
fn clap_error_json(argv: &str) -> serde_json::Value {
    let argv: Vec<String> = argv.split_whitespace().map(str::to_string).collect();
    let Err(e) = Cli::try_parse_from(&argv) else {
        panic!("`{argv:?}` must not parse");
    };
    let err = CliError::from_clap(&e, &argv, Cli::command());
    assert_eq!(err.code(), 2, "a suggestion never changes the exit code");
    serde_json::from_str(&err.render(true)).unwrap()
}

#[test]
fn a_mistyped_flag_or_subcommand_gets_did_you_mean() {
    for (argv, meant) in [
        ("barca run t p.py --refesh a", "Did you mean '--refresh'?"),
        ("barca get total p.py --jsn", "Did you mean '--json'?"),
        ("barca lst p.py", "Did you mean 'list'?"),
        // `stats` and `status` tie, one edit each: both, nothing else.
        ("barca statsu", "Did you mean 'stats' or 'status'?"),
        ("barca state rest", "Did you mean 'reset'?"),
    ] {
        let json = clap_error_json(argv);
        let remediation = json["remediation"].as_str().unwrap();
        assert!(remediation.starts_with(meant), "{argv}: {json}");
        assert_eq!(json["kind"], "usage", "{argv}");
        // clap's `-- --flag` tip is wrong advice for a typo.
        assert!(!json.to_string().contains("as a value"), "{argv}: {json}");
        // The human output has it on its own line, after the error line.
        let argv: Vec<String> = argv.split_whitespace().map(str::to_string).collect();
        let Err(e) = Cli::try_parse_from(&argv) else {
            unreachable!()
        };
        let human = CliError::from_clap(&e, &argv, Cli::command()).render(false);
        assert!(human.contains(&format!("\n\n{meant}\n")), "{human}");
    }
}

#[test]
fn an_unrelated_flag_or_subcommand_gets_no_guess() {
    for argv in ["barca get total p.py --frobnicate", "barca zzzzzz"] {
        let json = clap_error_json(argv);
        assert!(
            !json.to_string().to_lowercase().contains("did you mean"),
            "{argv}: {json}"
        );
        assert!(!json.to_string().contains("similar"), "{argv}: {json}");
    }
}

#[test]
fn an_unknown_target_suggests_the_closest_node() {
    let files = vec!["pipeline.py".to_string()];
    let e = CliError::from_barca(
        barca_service::BarcaError::AssetNotFound(
            "amount".into(),
            "pipeline.py:raw, pipeline.py:amounts, pipeline.py:report".into(),
        ),
        &Context {
            command: "get",
            files: files.clone(),
        },
    );
    assert_eq!(e.code(), 2);
    assert_eq!(
        e.remediation.as_deref(),
        Some(
            "Did you mean 'amounts'? Run `barca list pipeline.py` to see available assets and tasks."
        )
    );
    // The `barca list` pointer replaces the remediation and keeps the suggestion.
    let e = e.with_final_hint(barca_service::envelope::list_hint(&files));
    assert_eq!(
        e.remediation.as_deref(),
        Some(
            "Did you mean 'amounts'? Run `barca list pipeline.py` to see available assets and tasks."
        )
    );
    let human = e.render(false);
    assert!(
        human.starts_with("Asset 'amount' not found. Available: "),
        "{human}"
    );
    assert!(human.ends_with("\n\nDid you mean 'amounts'? Run `barca list pipeline.py` to see available assets and tasks."), "{human}");
}

#[test]
fn unknown_target_remediation_is_one_wording_on_every_command() {
    let files = vec!["pipeline.py".to_string()];
    for command in ["get", "run", "status", "stats"] {
        let e = CliError::from_barca(
            barca_service::BarcaError::AssetNotFound("nope".into(), "pipeline.py:a".into()),
            &Context {
                command,
                files: files.clone(),
            },
        );
        assert_eq!(
            e.remediation.as_deref(),
            Some("Run `barca list pipeline.py` to see available assets and tasks."),
            "{command}"
        );
    }
}

/// Only an unknown or ambiguous target points at `barca list` (#492).
#[test]
fn only_target_errors_end_with_the_list_hint() {
    let ctx = Context {
        command: "get",
        files: vec!["pipeline.py".to_string()],
    };
    let hint = "Run `barca list pipeline.py` to see available assets and tasks.";
    let remediation = |e: barca_service::BarcaError| CliError::from_barca(e, &ctx).remediation;
    assert_eq!(
        remediation(barca_service::BarcaError::AmbiguousTarget(
            "'x' matches more than one node".into()
        ))
        .as_deref(),
        Some(hint)
    );
    for e in [
        barca_service::BarcaError::Usage("'report' is a task — use `barca run` instead".into()),
        barca_service::BarcaError::Usage(
            "-o url needs a cloud artifact store\nUse -o path.".into(),
        ),
    ] {
        let r = remediation(e).unwrap_or_default();
        assert!(!r.contains("barca list"), "{r}");
    }
}

#[test]
fn list_hint_names_the_files_or_a_placeholder() {
    assert_eq!(
        list_hint(&[PathBuf::from("a.py"), PathBuf::from("my dir/b.py")]),
        "Run `barca list a.py 'my dir/b.py'` to see available assets and tasks."
    );
    assert_eq!(
        list_hint(&[]),
        "Run `barca list` to see available assets and tasks."
    );
}

#[test]
fn top_level_help_explains_discovery() {
    let text = Cli::command()
        .try_get_matches_from(["barca", "--help"])
        .unwrap_err()
        .to_string();
    assert!(text.contains("list      Discover assets, tasks and dependencies"));
    assert!(text.contains("barca docs <topic>"));
}

#[test]
fn fields_flag_exists_on_every_command_with_json_output() {
    let root = Cli::schema();
    for name in ["get", "run", "list", "history", "stats", "docs"] {
        let sub = root.find_subcommand(name).unwrap();
        assert!(
            sub.get_arguments().any(|a| a.get_id() == "fields"),
            "`barca {name}` emits JSON, so it needs --fields"
        );
    }
}

#[test]
fn list_shaped_commands_take_limit_and_all() {
    let root = Cli::schema();
    for name in ["list", "history"] {
        let sub = root.find_subcommand(name).unwrap();
        for flag in ["limit", "all"] {
            assert!(
                sub.get_arguments().any(|a| a.get_id() == flag),
                "`barca {name}` is list-shaped, so it needs --{flag}"
            );
        }
    }
}

#[test]
fn a_target_argument_is_a_comma_separated_list() {
    assert_eq!(parse_targets("total").unwrap(), vec!["total"]);
    assert_eq!(parse_targets("a,b").unwrap(), vec!["a", "b"]);
    assert_eq!(parse_targets("b,a,b").unwrap(), vec!["b", "a"]);
    assert_eq!(
        parse_targets("pipeline.py:a,b").unwrap(),
        vec!["pipeline.py:a", "b"]
    );
    for bad in ["a,,b", "a,", ",a"] {
        let err = parse_targets(bad).unwrap_err();
        assert!(err.contains("empty target name"), "{bad}: {err}");
    }
}

#[test]
fn several_targets_split_from_the_files() {
    let (target, files) = split_target_files(vec!["a,b".into(), "pipeline.py".into()]);
    assert_eq!(target.as_deref(), Some("a,b"));
    assert_eq!(files, vec![PathBuf::from("pipeline.py")]);
    // `get`/`run`: every word before the files is a target, joined into one list.
    let (target, files) = split_targets_files(vec![
        "a,b".into(),
        "c".into(),
        "pipeline.py".into(),
        "x".into(),
    ]);
    assert_eq!(target.as_deref(), Some("a,b,c"));
    assert_eq!(
        files,
        vec![PathBuf::from("pipeline.py"), PathBuf::from("x")]
    );
    assert_eq!(split_targets_files(vec!["p.py".into()]).0, None);
}

#[test]
fn json_flags_exist_on_inspection_commands() {
    let root = Cli::schema();
    for name in ["list", "history", "stats", "status", "docs"] {
        let sub = root.find_subcommand(name).unwrap();
        assert!(
            sub.get_arguments().any(|a| a.get_id() == "json"),
            "`barca {name}` needs a --json flag for machine-readable output"
        );
    }
}

/// One override family everywhere: every command that follows the TTY rule takes both
/// `--json` and `--pretty` (see output.rs), and the manual explains the rule.
#[test]
fn tty_aware_commands_take_json_and_pretty_and_the_rule_is_documented() {
    let root = Cli::schema();
    for name in ["get", "run", "list", "history", "stats"] {
        let sub = root.find_subcommand(name).unwrap();
        for flag in ["json", "pretty"] {
            assert!(
                sub.get_arguments().any(|a| a.get_id() == flag),
                "`barca {name}` needs --{flag}"
            );
        }
    }
    for name in ["get", "run"] {
        let help = after_help(root.find_subcommand(name).unwrap());
        assert!(
            help.contains("--pretty"),
            "`barca {name} --help` needs a --pretty example"
        );
    }
    let agents = docs::find("agents").expect("agents topic").body;
    for needle in ["BARCA_OUTPUT", "--pretty", "--json", "terminal"] {
        assert!(
            agents.contains(needle),
            "`barca docs agents` must mention {needle}"
        );
    }
    assert!(after_help(&root).contains("BARCA_OUTPUT"));
}

/// The README's Commands table names every command `barca --help` lists, and every `barca ...`
/// line in its bash blocks parses. The README is at the repo root, outside the crate, so the
/// check is skipped where it is absent (a packaged sdist).
#[test]
fn readme_commands_table_matches_the_cli() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../README.md");
    let Ok(readme) = std::fs::read_to_string(&path) else {
        return;
    };
    let rows: Vec<&str> = readme
        .lines()
        .filter(|l| l.starts_with("| `barca "))
        .collect();
    for sub in Cli::schema().get_subcommands() {
        let name = sub.get_name();
        if name == "help" {
            continue;
        }
        let listed = rows.iter().any(|l| {
            l.contains(&format!("`barca {name} ")) || l.contains(&format!("`barca {name}`"))
        });
        assert!(
            listed,
            "README.md's Commands table needs a `barca {name}` row"
        );
    }
    for line in command_lines(&readme, true) {
        assert_parses(&line, "README.md");
    }
}
