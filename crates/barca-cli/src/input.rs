//! Input validation, project roots, and output selection.

use crate::{
    args::{Cli, GetOutput, OutputMode, ServerFlags, StateCommand},
    error::{self, CliError, Context, ErrorKind, shell_quote},
    output::{self, Format, FormatFlags},
};
use std::path::{Path, PathBuf};

pub(crate) fn list_hint(files: &[PathBuf]) -> String {
    let files: Vec<String> = files
        .iter()
        .map(|f| f.to_string_lossy().into_owned())
        .collect();
    error::list_hint(&files)
}

/// A `get`/`run` usage error (exit 2). `msg` carries its own remediation after the first line,
/// if it has one: the `barca list` pointer belongs only to target errors (#492).
pub(crate) fn usage_error(msg: &str) -> CliError {
    CliError::from_prose(ErrorKind::Usage, msg)
}

/// A missing target (`barca run` without one): which targets exist is the fix, so it ends with
/// the `barca list` pointer, like an unknown target.
pub(crate) fn missing_target_error(msg: &str, files: &[PathBuf]) -> CliError {
    CliError::from_prose(ErrorKind::Usage, format!("{msg}\n\n{}", list_hint(files)))
}

/// Usage line for `barca get` / `barca run`.
pub(crate) fn usage_line(sub: &str) -> &'static str {
    match sub {
        "run" => RUN_USAGE,
        "status" => STATUS_USAGE,
        "evaluate" => EVALUATE_USAGE,
        _ => GET_USAGE,
    }
}

/// The cache policy of `get` / `run`: one vocabulary on both (`--refresh a,b`, `--no-cascade`,
/// `--refresh-all`).
pub(crate) fn cache_policy(
    refresh: Option<Vec<String>>,
    no_cascade: bool,
    refresh_all: bool,
) -> barca_service::cache::CachePolicy {
    use barca_service::cache::CachePolicy;
    match (refresh_all, refresh) {
        (true, _) => CachePolicy::RefreshAll {
            since: barca_service::time::now_secs_f64(),
        },
        (false, Some(names)) => CachePolicy::RefreshSelective {
            since: barca_service::time::now_secs_f64(),
            names,
            cascade: !no_cascade,
        },
        (false, None) => CachePolicy::CacheAware,
    }
}

/// Positionals in the wrong order: the first ends in `.py` and a later one does not. With
/// exactly one such name there is one valid reading, so the error prints the corrected command
/// (same files and flags, target first). With several it states the rule without guessing.
/// `raw` is the command line after the program name, used to carry the flags over.
pub(crate) fn wrong_order_error(sub: &str, args: &[String], raw: &[String]) -> Option<String> {
    let first = args.first()?;
    if !first.ends_with(".py") {
        return None;
    }
    let targets: Vec<&String> = args.iter().filter(|a| !a.ends_with(".py")).collect();
    let files: Vec<PathBuf> = args
        .iter()
        .filter(|a| a.ends_with(".py"))
        .map(PathBuf::from)
        .collect();
    match targets.as_slice() {
        [] => None,
        [target] => {
            // Flags: the raw command line minus the subcommand and the positionals, in order.
            let mut rest = raw;
            if rest.first().map(String::as_str) == Some(sub) {
                rest = &rest[1..];
            }
            let mut pending = args.iter().peekable();
            let flags: Vec<String> = rest
                .iter()
                .filter(|tok| {
                    if pending.peek() == Some(tok) {
                        pending.next();
                        false
                    } else {
                        true
                    }
                })
                .map(|t| shell_quote(t))
                .collect();
            let mut cmd = vec!["barca".to_string(), sub.to_string(), shell_quote(target)];
            cmd.extend(files.iter().map(|f| shell_quote(&f.to_string_lossy())));
            cmd.extend(flags);
            Some(format!(
                "error: the target comes before the files\n\n  {}",
                cmd.join(" ")
            ))
        }
        several => {
            let names: Vec<String> = several.iter().map(|t| format!("'{t}'")).collect();
            Some(format!(
                "error: the target comes before the files (found {} after '{first}')\n\n{}",
                names.join(", "),
                usage_line(sub)
            ))
        }
    }
}

/// A usage error (exit 2) with the corrected command when the positionals are in the wrong
/// order.
pub(crate) fn check_order(sub: &str, args: &[String]) -> Result<(), CliError> {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    match wrong_order_error(sub, args, &raw) {
        Some(msg) => Err(CliError::from_prose(ErrorKind::Usage, msg)),
        None => Ok(()),
    }
}

/// `--refresh a b`: a second word after the `--refresh` value. `get` and `run` take the words
/// before the files as targets, so that would silently make `b` a target; it is a usage error
/// instead (`--refresh` takes one comma-separated list). `raw` is the command line after the
/// program name. A lone target after the value (`--refresh a report p.py`) is the target.
pub(crate) fn refresh_words_error(sub: &str, args: &[String], raw: &[String]) -> Option<String> {
    let targets: Vec<&String> = args.iter().take_while(|a| !is_path_arg(a)).collect();
    if targets.len() < 2 {
        return None;
    }
    let at = raw
        .iter()
        .position(|t| t == "--refresh" || t.starts_with("--refresh="))?;
    let (value, next) = if let Some(v) = raw[at].strip_prefix("--refresh=") {
        (v.to_string(), raw.get(at + 1)?)
    } else {
        (raw.get(at + 1)?.clone(), raw.get(at + 2)?)
    };
    if !targets.contains(&next) {
        return None;
    }
    Some(format!(
        "error: '{next}' follows --refresh {value}; --refresh takes one comma-separated list.\n\n\
         If you meant to refresh several assets, join them with commas: --refresh {value},{next}\n\
         If '{next}' is another target, name the targets before the flags: \
         barca {sub} <target> {next} <files> --refresh {value}"
    ))
}

/// A usage error (exit 2) for `--refresh a b` ([`refresh_words_error`]).
pub(crate) fn check_refresh_words(sub: &str, args: &[String]) -> Result<(), CliError> {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    match refresh_words_error(sub, args, &raw) {
        Some(msg) => Err(CliError::from_prose(ErrorKind::Usage, msg)),
        None => Ok(()),
    }
}

/// Reject file arguments that are not `.py` files, with a hint for the two most common
/// mistakes: several assets passed to `--refresh` separated by spaces instead of commas, or a
/// target named after the files.
pub(crate) fn check_py_files(
    sub: &str,
    files: &[PathBuf],
    refresh: Option<&[String]>,
) -> Result<(), CliError> {
    let Some(bad) = files.iter().find(|f| !f.to_string_lossy().ends_with(".py")) else {
        return Ok(());
    };
    let bad = bad.to_string_lossy();
    let mut msg = format!("error: '{bad}' is not a .py file.");
    if let Some(names) = refresh {
        let mut all: Vec<String> = names.to_vec();
        all.push(bad.to_string());
        msg.push_str(&format!(
            "\n\nIf you meant to refresh several assets, join them with commas: --refresh {}",
            all.join(",")
        ));
    } else if matches!(sub, "get" | "run")
        && !bad.contains(['.', '/', '\\'])
        && files.iter().any(|f| f.to_string_lossy().ends_with(".py"))
    {
        // A bare name among the files is most often another target (#1160): the targets
        // come first, and one command plans, polls the sensors and backs up once for all.
        msg.push_str(&format!(
            "\n\nIf '{bad}' is another target, name the targets before the files: \
             barca {sub} <target> {bad} <files>"
        ));
    } else {
        msg.push_str(&format!("\n\nSee `barca {sub} --help`."));
    }
    Err(usage_error(&msg))
}

pub(crate) const GET_USAGE: &str =
    "Usage: barca get [TARGET...] <FILES>... [--refresh a,b [--no-cascade] | --refresh-all]";
pub(crate) const EVALUATE_USAGE: &str =
    "Usage: barca evaluate <TARGET>... [FILES]... --given NODE=VALUE [--given NODE=VALUE]...";
pub(crate) const STATUS_USAGE: &str = "Usage: barca status [TARGET] <FILES>...";
pub(crate) const RUN_USAGE: &str =
    "Usage: barca run <TARGET>... <FILES>... [--refresh a,b | --refresh-all]";

/// An error from a `get`/`run`. An unknown or ambiguous target ends with the `barca list`
/// pointer naming `files`; every other error (task/asset misuse, an unknown `--refresh` name,
/// `-o url` without a cloud store, a removed setting) carries its own remediation (#492).
pub(crate) fn get_run_error(
    e: barca_service::BarcaError,
    ctx: &Context,
    files: &[PathBuf],
) -> CliError {
    let target = error::names_a_target(&e);
    let err = CliError::from_barca(e, ctx);
    if target {
        err.with_final_hint(list_hint(files))
    } else {
        err
    }
}

/// Whether this invocation's output mode is JSON, which makes errors a JSON envelope on
/// stderr (see error.rs). It follows the same rule as results (output.rs): get/run/list/
/// history/stats print JSON when a flag or BARCA_OUTPUT says so, or when stdout is not a
/// terminal; `plan` is always JSON; `docs` only with `--json`.
pub(crate) fn json_output(cli: &Cli) -> bool {
    match cli {
        Cli::Get {
            output,
            format,
            fields,
            ..
        } => get_mode(*output, None, *format, fields.as_deref())
            .is_ok_and(|m| m.shape == barca_service::report::GetShape::Json),
        Cli::Run {
            output,
            format,
            fields,
            ..
        } => get_run_mode(*output, *format, fields.as_deref())
            .is_ok_and(|m| matches!(m, OutputMode::Json)),
        Cli::Plan { .. } | Cli::Graph { .. } | Cli::Evaluate { .. } => true,
        Cli::History { format, fields, .. }
        | Cli::Stats { format, fields, .. }
        | Cli::List { format, fields, .. }
        | Cli::Status { format, fields, .. } => {
            fields_json(*format, fields.as_deref()).unwrap_or(false)
        }
        Cli::Docs { json, fields, .. } => *json || fields.is_some(),
        Cli::Sql { format, .. }
        | Cli::Logs { format, .. }
        | Cli::Cancel { format, .. }
        | Cli::Queue { format, .. }
        | Cli::Pin { format, .. }
        | Cli::Unpin { format, .. }
        | Cli::Pause { format, .. }
        | Cli::Resume { format, .. }
        | Cli::Doctor { format, .. }
        | Cli::Gc { format, .. } => is_json(*format),
        Cli::State { command } => match command {
            StateCommand::Backups { format, .. }
            | StateCommand::Restore { format, .. }
            | StateCommand::Reset { format, .. } => is_json(*format),
        },
        Cli::Serve { .. } | Cli::Tokens { .. } | Cli::Version => false,
    }
}

/// The subcommand an invocation names, as typed.
pub(crate) fn command_name(cli: &Cli) -> &'static str {
    match cli {
        Cli::Get { .. } => "get",
        Cli::Run { .. } => "run",
        Cli::Plan { .. } => "plan",
        Cli::Graph { .. } => "graph",
        Cli::Evaluate { .. } => "evaluate",
        Cli::Doctor { .. } => "doctor",
        Cli::Stats { .. } => "stats",
        Cli::Pin { .. } => "pin",
        Cli::Unpin { .. } => "unpin",
        Cli::Serve { .. } => "serve",
        Cli::List { .. } => "list",
        Cli::Sql { .. } => "sql",
        Cli::Status { .. } => "status",
        Cli::History { .. } => "history",
        Cli::Cancel { .. } => "cancel",
        Cli::Queue { .. } => "queue",
        Cli::Pause { .. } => "pause",
        Cli::Resume { .. } => "resume",
        Cli::Gc { .. } => "gc",
        Cli::Logs { .. } => "logs",
        Cli::State { .. } => "state",
        Cli::Docs { .. } => "docs",
        Cli::Version => "version",
        Cli::Tokens { .. } => "tokens",
    }
}

/// The command name and files of an invocation, for remediation hints.
pub(crate) fn context(cli: &Cli) -> Context {
    let paths = |files: &[PathBuf]| files.iter().map(|p| p.display().to_string()).collect();
    let files = match cli {
        Cli::Graph { source, .. } => paths(std::slice::from_ref(source)),
        Cli::Get { args, .. }
        | Cli::Run { args, .. }
        | Cli::Status { args, .. }
        | Cli::Evaluate { args, .. } => paths(&split_positionals(cli, args.clone()).1),
        Cli::Plan { files, .. }
        | Cli::Doctor { files, .. }
        | Cli::Stats { files, .. }
        | Cli::Pin { files, .. }
        | Cli::Unpin { files, .. }
        | Cli::Serve { files, .. }
        | Cli::List { files, .. }
        | Cli::Sql { files, .. } => paths(files),
        Cli::History { .. }
        | Cli::Cancel { .. }
        | Cli::Queue { .. }
        | Cli::Pause { .. }
        | Cli::Resume { .. }
        | Cli::Gc { .. }
        | Cli::Logs { .. }
        | Cli::State { .. }
        | Cli::Docs { .. }
        | Cli::Version
        | Cli::Tokens { .. } => Vec::new(),
    };
    Context {
        command: command_name(cli),
        files,
    }
}

/// `--env` of a command that may go to this project's server.
pub(crate) fn env_of(cli: &Cli) -> Option<&str> {
    match cli {
        Cli::Get { env, .. }
        | Cli::Run { env, .. }
        | Cli::Status { env, .. }
        | Cli::History { env, .. }
        | Cli::Stats { env, .. }
        | Cli::Logs { env, .. }
        | Cli::Sql { env, .. }
        | Cli::Queue { env, .. }
        | Cli::Pause { env, .. }
        | Cli::Resume { env, .. }
        | Cli::Pin { env, .. }
        | Cli::Unpin { env, .. }
        | Cli::Cancel { env, .. }
        | Cli::Evaluate { env, .. }
        | Cli::Gc { env, .. } => env.as_deref(),
        _ => None,
    }
}

/// `barca sql -f FILE`: read the file where the command was typed (`-` is stdin) and leave its
/// text as the query. No query is typed with `-f`, so the word clap took for one is the first
/// Python file.
pub(crate) fn read_sql_file(cli: &mut Cli) -> Result<(), String> {
    let Cli::Sql {
        query,
        files,
        file: Some(file),
        ..
    } = cli
    else {
        return Ok(());
    };
    if let Some(first) = query.take() {
        files.insert(0, PathBuf::from(first));
    }
    let text = if file.as_os_str() == "-" {
        std::io::read_to_string(std::io::stdin())
            .map_err(|e| format!("cannot read the SQL statements from stdin: {e}"))?
    } else {
        std::fs::read_to_string(&*file)
            .map_err(|e| format!("cannot read the SQL file {}: {e}", file.display()))?
    };
    *query = Some(text);
    Ok(())
}

/// `barca evaluate --given NODE=@file`: the file is named where the command was typed, so its
/// path is made absolute before the project root is entered. It is read by the command.
pub(crate) fn locate_given_files(cli: &mut Cli) -> Result<(), String> {
    let Cli::Evaluate { given, .. } = cli else {
        return Ok(());
    };
    for entry in given.iter_mut() {
        // At the first `=`, as the request splits it: an inline value may hold `=@` itself
        // (`--given 's="k=@v"'`), and is not a file.
        let Some((node, file)) = entry
            .split_once('=')
            .and_then(|(node, value)| Some((node, value.strip_prefix('@')?)))
        else {
            continue;
        };
        if Path::new(file).is_absolute() {
            continue;
        }
        let cwd = std::env::current_dir()
            .map_err(|e| format!("cannot determine the working directory: {e}"))?;
        *entry = format!("{node}=@{}", cwd.join(file).display());
    }
    Ok(())
}

/// Whether the command line named files (before discovery fills them in at the project root).
pub(crate) fn files_given(cli: &Cli) -> bool {
    match cli {
        Cli::Get { args, .. }
        | Cli::Run { args, .. }
        | Cli::Status { args, .. }
        | Cli::Evaluate { args, .. } => !split_positionals(cli, args.clone()).1.is_empty(),
        Cli::Stats { files, .. }
        | Cli::Pin { files, .. }
        | Cli::Unpin { files, .. }
        | Cli::Sql { files, .. } => !files.is_empty(),
        _ => false,
    }
}

/// Forget the files discovery found for a command that named none ([`files_given`]): a server
/// then uses every file it has deployed.
pub(crate) fn drop_discovered_files(cli: &mut Cli) {
    let several = several_targets(cli);
    match cli {
        Cli::Get { args, .. }
        | Cli::Run { args, .. }
        | Cli::Status { args, .. }
        | Cli::Evaluate { args, .. } => {
            // The target words stay as typed (the usage checks read them).
            args.truncate(target_words(several, args));
        }
        Cli::Stats { files, .. }
        | Cli::Pin { files, .. }
        | Cli::Unpin { files, .. }
        | Cli::Sql { files, .. } => files.clear(),
        _ => {}
    }
}

/// The `--server` / `--local` flags of the commands `dispatch` places by them: every command
/// whose row in `route::ROUTES` takes the flags, except `doctor`, which reads its own (a test
/// in `route` holds this to the table).
pub(crate) fn server_flags(cli: &Cli) -> Option<&ServerFlags> {
    match cli {
        Cli::Get { server, .. }
        | Cli::Run { server, .. }
        | Cli::Status { server, .. }
        | Cli::List { server, .. }
        | Cli::History { server, .. }
        | Cli::Stats { server, .. }
        | Cli::Pin { server, .. }
        | Cli::Unpin { server, .. }
        | Cli::Logs { server, .. }
        | Cli::Cancel { server, .. }
        | Cli::Queue { server, .. }
        | Cli::Pause { server, .. }
        | Cli::Resume { server, .. }
        | Cli::Gc { server, .. }
        | Cli::Evaluate { server, .. }
        | Cli::Sql { server, .. } => Some(server),
        _ => None,
    }
}

/// The get/run output mode. `--fields` trims JSON, so it implies JSON; combined with an
/// explicit human mode (`-o value`, `-o pretty`, `--pretty`) it is a usage error.
pub(crate) fn get_run_mode(
    output: Option<OutputMode>,
    format: FormatFlags,
    fields: Option<&[String]>,
) -> Result<OutputMode, CliError> {
    if fields.is_none() {
        return Ok(OutputMode::resolve(output, format));
    }
    match (output, format.pretty) {
        (Some(OutputMode::Value | OutputMode::Pretty), _) | (_, true) => Err(CliError::from_prose(
            ErrorKind::Usage,
            "error: --fields applies to JSON output\nDrop -o/--pretty, or use --json.",
        )),
        _ => Ok(OutputMode::Json),
    }
}

/// What `barca get` prints: its shape on stdout and whether it returns paths or values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct GetMode {
    pub cached_only: Option<barca_service::cached::Tier>,
    pub shape: barca_service::report::GetShape,
    pub values: bool,
    /// `-o url`: sign each returned artifact for this many seconds.
    pub url_expires: Option<u64>,
}

/// Default lifetime of a `-o url` link: one hour.
pub(crate) const DEFAULT_URL_EXPIRES_SECS: u64 = 3600;
/// Longest lifetime of a `-o url` link: 7 days (the SigV4 and Azure delegation key limit).
pub(crate) const MAX_URL_EXPIRES_SECS: u64 = 7 * 24 * 3600;

/// `--expires`: `30m`, `12h`, `7d`, `45s` or plain seconds, from 1 second to 7 days. The same
/// limits as `barca.signed_url` in Python (`_storage.expiry_seconds`); the shared cases are in
/// `expiry_cases.json`.
pub(crate) fn parse_expires(text: &str) -> Result<u64, String> {
    let t = text.trim();
    let (digits, unit) = match t.char_indices().last() {
        Some((i, c)) if c.is_ascii_alphabetic() => (&t[..i], c.to_ascii_lowercase()),
        _ => (t, 's'),
    };
    let scale = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86_400,
        _ => 0,
    };
    let invalid =
        || format!("--expires '{text}' is not a duration: use 30m, 12h, 7d or a number of seconds");
    if scale == 0 || digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let n: u64 = digits.parse().map_err(|_| invalid())?;
    let secs = n.saturating_mul(scale);
    if secs == 0 {
        return Err(format!("--expires '{text}' must be at least 1 second"));
    }
    if secs > MAX_URL_EXPIRES_SECS {
        return Err(format!(
            "--expires '{text}' is longer than the maximum of 7d ({MAX_URL_EXPIRES_SECS} seconds)\n\
             A signed URL cannot be revoked before it expires; use 7d or less."
        ));
    }
    Ok(secs)
}

impl GetMode {
    /// The mode `--dry-run` reports in (it returns nothing, so only the shape matters).
    pub(crate) fn explain_mode(self) -> OutputMode {
        use barca_service::report::GetShape;
        match (self.shape, self.values) {
            (GetShape::Json, _) => OutputMode::Json,
            (GetShape::Bare, true) => OutputMode::Value,
            _ => OutputMode::Pretty,
        }
    }
}

/// Resolve `barca get`'s output. `-o path|value` chooses what is returned; alone it prints only
/// that (`Bare`), with `--json` (or `--fields`) the JSON result and with `--pretty` the summary.
/// Without them, paths are returned and the shared rule (`--json` / `--pretty`, BARCA_OUTPUT,
/// the terminal) decides between JSON and the summary. `-o json|pretty` are the older spellings
/// of `--json|--pretty` and cannot be combined with them.
pub(crate) fn get_mode(
    output: Option<GetOutput>,
    expires: Option<&str>,
    format: FormatFlags,
    fields: Option<&[String]>,
) -> Result<GetMode, CliError> {
    use barca_service::report::GetShape;
    let usage = |msg: &str| Err(CliError::from_prose(ErrorKind::Usage, msg.to_string()));
    let explicit = format.json || format.pretty;
    let url_expires = match (output, expires) {
        (Some(GetOutput::Url), Some(e)) => match parse_expires(e) {
            Ok(secs) => Some(secs),
            Err(msg) => return usage(&format!("error: {msg}")),
        },
        (Some(GetOutput::Url), None) => Some(DEFAULT_URL_EXPIRES_SECS),
        (_, Some(_)) => {
            return usage(
                "error: --expires applies only to -o url\n\
                 Add -o url to print signed links, or drop --expires.",
            );
        }
        (_, None) => None,
    };
    let (shape, values) = match output {
        Some(GetOutput::Json | GetOutput::Pretty) if explicit => {
            return usage(
                "error: -o json|pretty and --json/--pretty both set the output format\n\
                 Use one: --json or --pretty (with -o path or -o value to choose what is returned).",
            );
        }
        Some(GetOutput::Json) => (GetShape::Json, false),
        Some(GetOutput::Pretty) => (GetShape::Pretty, false),
        Some(o @ (GetOutput::Path | GetOutput::Value | GetOutput::Url)) => {
            let shape = if format.json || fields.is_some() {
                GetShape::Json
            } else if format.pretty {
                GetShape::Pretty
            } else {
                GetShape::Bare
            };
            (shape, o == GetOutput::Value)
        }
        None if fields.is_some() && !format.pretty => (GetShape::Json, false),
        None => match output::resolve(format.explicit()) {
            Format::Json => (GetShape::Json, false),
            Format::Pretty => (GetShape::Pretty, false),
        },
    };
    if fields.is_some() && shape != GetShape::Json {
        return usage(
            "error: --fields applies to JSON output\nDrop -o pretty/--pretty, or use --json.",
        );
    }
    Ok(GetMode {
        cached_only: None,
        shape,
        values,
        url_expires,
    })
}

/// Whether an inspection command prints JSON. `--fields` implies JSON; with `--pretty` it is a
/// usage error.
pub(crate) fn fields_json(
    format: FormatFlags,
    fields: Option<&[String]>,
) -> Result<bool, CliError> {
    match (fields, format.pretty) {
        (Some(_), true) => Err(CliError::from_prose(
            ErrorKind::Usage,
            "error: --fields applies to JSON output\nDrop --pretty, or use --json.",
        )),
        (Some(_), false) => Ok(true),
        (None, _) => Ok(is_json(format)),
    }
}

/// Apply `--fields` to `barca docs` JSON: each `topics[]` entry, or the single topic object.
pub(crate) fn project_docs_json(out: String, fields: Option<&[String]>) -> String {
    let Some(fields) = fields else { return out };
    let Ok(mut v) = serde_json::from_str::<serde_json::Value>(&out) else {
        return out;
    };
    if v.get("topics").is_some() {
        barca_service::report::project_key(&mut v, "topics", Some(fields));
    } else {
        barca_service::report::project_one(&mut v, fields);
    }
    serde_json::to_string_pretty(&v).unwrap_or_default() + "\n"
}

/// Change into the project root (the nearest barca.toml at or above the cwd, else the cwd) and
/// turn the file arguments into the project's file list: paths are rebased onto the root, and
/// directories, or no files at all, are expanded by tree discovery (`barca_service::discover`).
/// A note on stderr names the root when it is not the cwd.
pub(crate) fn enter_project_root(cli: &mut Cli) -> Result<(), barca_service::BarcaError> {
    use barca_service::BarcaError;
    let cwd = std::env::current_dir()
        .map_err(|e| BarcaError::Other(format!("cannot determine cwd: {e}")))?;
    let root = barca_service::config::find_root(&cwd).unwrap_or_else(|| cwd.clone());
    if root != cwd {
        std::env::set_current_dir(&root).map_err(|e| {
            BarcaError::Other(format!(
                "cannot change into project root {}: {e}",
                root.display()
            ))
        })?;
        barca_service::errln!(
            "barca: project root: {} ({} found above the cwd)",
            root.display(),
            barca_service::config::CONFIG_FILE
        );
    }
    let rebase = |p: &Path| barca_service::config::rebase_onto_root(p, &cwd, &root);
    // Discovery needs [discovery] from barca.toml; an invalid file is reported here once.
    let mut discovery: Option<barca_service::config::DiscoveryToml> = None;
    let mut expand = |files: Vec<PathBuf>| -> Result<Vec<PathBuf>, BarcaError> {
        let files: Vec<PathBuf> = files.iter().map(|f| rebase(f)).collect();
        // A stray non-path argument (`--refresh a b`) is left for the usage checks to explain.
        if files
            .iter()
            .any(|f| !f.to_string_lossy().ends_with(".py") && !f.is_dir())
        {
            return Ok(files);
        }
        let walk = files.is_empty() || files.iter().any(|f| f.is_dir());
        if !walk {
            return Ok(files);
        }
        if discovery.is_none() {
            discovery = Some(
                barca_service::config::load_toml(Path::new("."))?
                    .and_then(|t| t.discovery)
                    .unwrap_or_default(),
            );
        }
        let cfg = discovery.as_ref().expect("loaded above");
        Ok(
            barca_service::discover::discover(Path::new("."), &files, cfg)?
                .into_iter()
                .map(PathBuf::from)
                .collect(),
        )
    };
    let several = several_targets(cli);
    match cli {
        Cli::Graph { source, .. } => {
            if source != Path::new("-") {
                *source = rebase(source);
            }
        }
        Cli::Get { args, .. }
        | Cli::Run { args, .. }
        | Cli::Status { args, .. }
        | Cli::Evaluate { args, .. } => {
            // The target words stay as typed (the usage checks read them).
            let files: Vec<PathBuf> = args
                .split_off(target_words(several, args))
                .into_iter()
                .map(PathBuf::from)
                .collect();
            // A target with stray words after it (wrong order) is left for check_order.
            let files = if files.iter().all(|f| is_path_arg(&f.to_string_lossy())) {
                expand(files)?
            } else {
                files
            };
            args.extend(files.iter().map(|f| f.to_string_lossy().into_owned()));
        }
        Cli::Plan { files, .. }
        | Cli::Stats { files, .. }
        | Cli::Pin { files, .. }
        | Cli::Unpin { files, .. }
        | Cli::Serve { files, .. }
        | Cli::Sql { files, .. }
        | Cli::List { files, .. } => {
            *files = expand(std::mem::take(files))?;
        }
        Cli::Doctor { files, .. } => {
            *files = files.iter().map(|file| rebase(file)).collect();
        }
        Cli::History { .. }
        | Cli::Gc { .. }
        | Cli::Logs { .. }
        | Cli::Cancel { .. }
        | Cli::Queue { .. }
        | Cli::Pause { .. }
        | Cli::Resume { .. }
        | Cli::State { .. }
        | Cli::Docs { .. }
        | Cli::Version
        | Cli::Tokens { .. } => {}
    }
    Ok(())
}

/// Whether a positional names files rather than a target: a `.py` file, a path written with a
/// trailing `/`, `.` or `..`, or an existing directory written with a `/` in it. A bare word is
/// always a target, even when a directory has that name (write `name/` for the directory).
pub(crate) fn is_path_arg(arg: &str) -> bool {
    arg.ends_with(".py")
        || arg.ends_with('/')
        || arg == "."
        || arg == ".."
        || (arg.contains('/') && !arg.contains(':') && Path::new(arg).is_dir())
}

/// Split the positionals of `get`/`run` into (optional target list, files): the leading
/// arguments that do not name files ([`is_path_arg`]) are targets, joined into one
/// comma-separated list (`a b` is `a,b`, and `a,b c` is `a,b,c`), and the rest are files.
pub(crate) fn split_targets_files(args: Vec<String>) -> (Option<String>, Vec<PathBuf>) {
    let n = target_words(true, &args);
    let mut args = args.into_iter();
    let targets: Vec<String> = args.by_ref().take(n).collect();
    let files = args.map(PathBuf::from).collect();
    let target = (!targets.is_empty()).then(|| targets.join(","));
    (target, files)
}

/// The (optional target, files) of a `get`, `run` or `status`: `status` takes one target
/// argument ([`split_target_files`]), `get` and `run` several ([`split_targets_files`]).
pub(crate) fn split_positionals(cli: &Cli, args: Vec<String>) -> (Option<String>, Vec<PathBuf>) {
    split_for(several_targets(cli), args)
}

/// Whether a command's positionals may start with several targets (`get`, `run`).
fn several_targets(cli: &Cli) -> bool {
    matches!(
        cli,
        Cli::Get { .. } | Cli::Run { .. } | Cli::Evaluate { .. }
    )
}

/// How many of the leading positionals are target words: all those before the first file
/// for `get`/`run`, at most one for `status`.
fn target_words(several: bool, args: &[String]) -> usize {
    let n = args.iter().take_while(|a| !is_path_arg(a)).count();
    if several { n } else { n.min(1) }
}

fn split_for(several: bool, args: Vec<String>) -> (Option<String>, Vec<PathBuf>) {
    if several {
        split_targets_files(args)
    } else {
        split_target_files(args)
    }
}

/// Split the raw positional args into (optional target, files).
/// If the first arg names files (`is_path_arg`), all args are files (no target).
/// Otherwise, the first arg is the target and the rest are files.
pub(crate) fn split_target_files(args: Vec<String>) -> (Option<String>, Vec<PathBuf>) {
    if args.is_empty() {
        return (None, Vec::new());
    }
    if is_path_arg(&args[0]) {
        // All args are files.
        let files = args.into_iter().map(PathBuf::from).collect();
        (None, files)
    } else {
        // First arg is the target, rest are files.
        let target = args[0].clone();
        let files = args[1..].iter().map(PathBuf::from).collect();
        (Some(target), files)
    }
}

/// Split a target argument into its comma-separated names (`a,b` -> `[a, b]`), dropping
/// repeats. An empty name (`a,,b`, `a,`) is a usage error.
pub(crate) fn parse_targets(raw: &str) -> Result<Vec<String>, String> {
    let mut out: Vec<String> = Vec::new();
    for name in raw.split(',') {
        if name.is_empty() {
            return Err(format!(
                "error: empty target name in '{raw}'\n\n\
                 Separate several targets with single commas, no spaces: barca run a,b pipeline.py"
            ));
        }
        if !out.iter().any(|n| n == name) {
            out.push(name.to_string());
        }
    }
    Ok(out)
}

/// The target list of `get`/`run` (empty when no target was given); a malformed list is a
/// usage error (exit 2).
pub(crate) fn targets_arg(target: Option<&str>) -> Result<Vec<String>, CliError> {
    match target.map(parse_targets) {
        None => Ok(Vec::new()),
        Some(Ok(names)) => Ok(names),
        Some(Err(msg)) => Err(usage_error(&msg)),
    }
}

/// Inspection commands use the shared output rule.
pub(crate) fn is_json(flags: FormatFlags) -> bool {
    output::resolve(flags.explicit()) == Format::Json
}

#[cfg(test)]
mod expiry_tests {
    use super::*;

    /// The cases `python/tests/test_signed_urls.py` also checks against `barca.signed_url`.
    #[test]
    fn expires_follows_the_shared_table() {
        let cases: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("expiry_cases.json")).unwrap();
        for case in cases {
            let input = case["input"].as_str().unwrap();
            let got = parse_expires(input);
            match case["error"].as_str() {
                None => assert_eq!(got, Ok(case["seconds"].as_u64().unwrap()), "{input}"),
                Some(kind) => {
                    let msg = got.expect_err(input);
                    let expected = match kind {
                        "too_long" => "longer than the maximum of 7d",
                        "too_short" => "at least 1 second",
                        _ => "is not a duration",
                    };
                    assert!(msg.contains(expected), "{input}: {msg}");
                }
            }
        }
    }

    #[test]
    fn expires_needs_o_url_and_defaults_to_an_hour() {
        let flags = FormatFlags::default();
        let mode = get_mode(Some(GetOutput::Url), None, flags, None).unwrap();
        assert_eq!(mode.url_expires, Some(DEFAULT_URL_EXPIRES_SECS));
        assert_eq!(mode.shape, barca_service::report::GetShape::Bare);
        let mode = get_mode(Some(GetOutput::Url), Some("30m"), flags, None).unwrap();
        assert_eq!(mode.url_expires, Some(1800));
        assert!(get_mode(Some(GetOutput::Path), Some("1h"), flags, None).is_err());
        assert!(get_mode(None, Some("1h"), flags, None).is_err());
        assert!(get_mode(Some(GetOutput::Url), Some("8d"), flags, None).is_err());
        assert_eq!(get_mode(None, None, flags, None).unwrap().url_expires, None);
    }
}
