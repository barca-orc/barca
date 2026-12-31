//! Argument schema and command help.

use crate::{
    bounded,
    output::{self, Format, FormatFlags},
};
use clap::{Parser, ValueEnum, builder::PossibleValuesParser};
use std::path::PathBuf;

/// `-o` on get/run. Without `-o`, `--json` / `--pretty` / BARCA_OUTPUT / the terminal decide.
#[derive(Clone, Copy, Debug, ValueEnum)]
pub(crate) enum OutputMode {
    /// One-line JSON (default when stdout is not a terminal)
    Json,
    /// Just the final_output value, pretty-printed
    Value,
    /// Human-friendly with timing info (default when stdout is a terminal)
    Pretty,
}

impl From<OutputMode> for barca_service::report::ResultFormat {
    fn from(mode: OutputMode) -> Self {
        match mode {
            OutputMode::Json => Self::Json,
            OutputMode::Value => Self::Value,
            OutputMode::Pretty => Self::Pretty,
        }
    }
}

impl OutputMode {
    /// `-o` wins; otherwise the shared rule in `output::resolve`.
    pub(crate) fn resolve(o: Option<OutputMode>, flags: FormatFlags) -> OutputMode {
        o.unwrap_or_else(|| match output::resolve(flags.explicit()) {
            Format::Json => OutputMode::Json,
            Format::Pretty => OutputMode::Pretty,
        })
    }
}

/// `-o` on get. `path` and `value` choose what is returned and print only that, unless
/// `--json` (or `--pretty`) asks for the whole result; `json` and `pretty` are the older
/// spellings of `--json` and `--pretty`.
/// `--queue` of `get` and `run`: where the run joins a server's run queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum QueueArg {
    /// Ahead of waiting scheduled runs, behind earlier requests (the default)
    Next,
    /// Behind every waiting run, scheduled ones included
    Last,
    /// Ahead of every waiting run, where the server allows it (`[server] queue_first`)
    First,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum GetOutput {
    /// Artifact paths, one per line (one per selected partition key); the default
    Path,
    /// The value, pretty-printed (a mapping of key to value for a partitioned target)
    Value,
    /// A signed HTTPS URL to each artifact in the store, one per line (experimental)
    Url,
    /// One-line JSON, as --json
    Json,
    /// Summary and paths for people, as --pretty
    Pretty,
}

#[derive(clap::Subcommand, Debug)]
pub(crate) enum TokenCommand {
    /// Print a one-use 15-minute bootstrap code; replaces any unconsumed grant
    #[command(
        after_help = "Examples:\n  barca tokens bootstrap    # on the deployed host, in the project root",
        after_long_help = "Examples:\n  barca tokens bootstrap    # on the deployed host, in the project root"
    )]
    Bootstrap,
}

/// `--stream` on logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum LogStreamArg {
    /// What the steps printed to stdout
    Stdout,
    /// What the steps wrote to stderr: logging, warnings, tracebacks of failed attempts
    Stderr,
}

impl From<LogStreamArg> for barca_service::LogStream {
    fn from(arg: LogStreamArg) -> Self {
        match arg {
            LogStreamArg::Stdout => Self::Stdout,
            LogStreamArg::Stderr => Self::Stderr,
        }
    }
}

// `--server [<URL>]` and `--local`: where a command runs (RFC-0007 §3.1; the project socket,
// #1056). On the commands whose row in `route::ROUTES` takes them (`doctor` declares its own
// pair, with its own help); the other commands always run here. A test in `route` holds the
// table and these flags to each other.
#[derive(clap::Args, Clone, Debug, Default)]
pub(crate) struct ServerFlags {
    /// Run this command on a barca server (`barca serve`) and print its result here: the URL
    /// given, or with no URL the configured one (BARCA_SERVER, else [server] url in
    /// barca.toml). Without it, a `barca serve` running in this project is used the same way
    /// (found by its socket under .barca/); get, run, status, history, stats and logs are answered by a
    /// configured server, and sql resolves its views from it (the query always runs here)
    #[arg(
        long,
        value_name = "URL",
        num_args = 0..=1,
        default_missing_value = "",
        conflicts_with = "local"
    )]
    #[arg(help = "Use a server (URL or configured); get/run execute its deployed code", long_help = None)]
    pub(crate) server: Option<String>,
    /// Ignore any server for this command, a configured one and a `barca serve` running in
    /// this project: run on this machine against its own ledger and records; nothing is read
    /// from or sent to a server
    #[arg(long)]
    #[arg(help = "Run on this machine; ignore a configured server and this project's barca serve", long_help = None)]
    pub(crate) local: bool,
}

// ─── Help text ────────────────────────────────────────────────────────────────
//
// Every command carries runnable examples. The tests in tests.rs parse each
// `barca ...` example line against the real CLI, so these cannot drift from the flags.
// When you add or change a flag, update the examples here and the matching `barca docs`
// topic in crates/barca-cli/docs/.

const TOP_HELP: &str = "\
Examples:
  barca get report                            # get an asset; reuse unchanged results
  barca run publish                           # run a task and its dependencies
  barca get report --partition customer=acme   # select one partition
  barca get report --server http://host:8274   # run deployed code there

Learn: barca <command> --help | barca <command> --examples | barca docs <topic>
Agents: barca docs skill; full contract: barca docs agents
Output: --json for structured results; --pretty for people; BARCA_OUTPUT sets the default.";

const ROOT_HELP: &str = "\
{about}

Usage: {usage}

Run:
  get       Get an asset; reuse unchanged results
  run       Run a task and its dependencies
  serve     Manage runs, schedules and results on a server

Inspect:
  list      Discover assets, tasks and dependencies
  status    See what is cached or needs updating
  history   Inspect previous runs
  logs      Read a run's output

Tools:
  plan      Inspect the execution plan as JSON
  graph     Plan or run a local JSON graph document (experimental)
  evaluate  Return assets for values given in place of others (experimental)
  doctor    Check project prerequisites
  stats     Inspect asset execution statistics
  pin       Hold an asset at an earlier result
  unpin     Release a pinned asset
  sql       Query cached results with SQL
  cancel    Cancel a server run
  queue     Inspect or control the server queue
  pause     Hold assets back from scheduled runs (server)
  resume    Let paused assets run on schedule again
  gc        Free cache space
  state     Manage metadata backups
  tokens    Bootstrap project token access

Learn:
  docs      Read the built-in manual or list topics
  version   Print version information
  help      Show command help

Options:
{options}{after-help}";

/// Default help is a small recipe; --examples retains every tested example.
fn quick_help(name: &str, examples: &str) -> String {
    let selected: Vec<&str> = match name {
        "get" => vec![
            "  barca get report",
            "  barca get report --dry-run --json",
            "  barca get report --partition customer=acme",
        ],
        "run" => vec![
            "  barca run publish",
            "  barca run publish --server http://host:8274",
        ],
        _ => examples
            .lines()
            .filter(|line| line.trim_start().starts_with("barca "))
            .take(3)
            .collect(),
    };
    let more = examples
        .lines()
        .find(|line| line.starts_with("More:"))
        .unwrap_or("More: barca docs");
    format!(
        "Examples:\n{}\n\nAll examples: barca {name} --examples\n{more}",
        selected.join("\n")
    )
}

const GET_HELP: &str = "\
Examples:
  barca get total pipeline.py --cached-only          # latest completed result: disk, then store, else CacheMiss
  barca get total pipeline.py --cached-only=local    # disk only; no store calls or computation
  BARCA_REMOTE=off barca get total pipeline.py   # local artifacts and history for this process
  barca get total                          # find `total` anywhere in the project and get it
  barca get total pipeline.py --json --fields id,status,elapsed_seconds,attempts   # timing and retries
  barca get total pipelines/               # only read files under pipelines/
  barca get                                # every asset and sensor in the project, never tasks
  barca get pipeline.py                    # every asset and sensor, never tasks; prints the last asset's path
  barca get total pipeline.py              # one target and only its upstream cone
  barca get total,orders pipeline.py       # several targets in one run; shared upstream runs once
  barca get total orders pipeline.py       # the same run: targets separated by spaces
  barca get total pipeline.py other.py     # target defined across several files
  barca get orders pipeline.py --refresh orders --json  # check recomputed artifact bytes
  barca get total pipeline.py --refresh-all        # recompute everything in that cone
  barca get total pipeline.py --refresh clean      # recompute clean and everything downstream of it
  barca get total pipeline.py --refresh 'clean[account=A],clean[account=C]' # refresh a set; retain full DAG
  barca get total pipeline.py --refresh clean --no-cascade   # recompute only clean
  barca get total pipeline.py --dry-run    # what would run vs come from cache; no steps execute
  barca get total pipeline.py --dry-run --json   # also `uploads`: results still waiting for the store
  barca get scored pipeline.py --dry-run --json  # partitions.changed: per key, what changed (a dict sensor's new value)
  barca get total pipeline.py --dry-run --poll-sensors --json   # run the sensors, record nothing: up_to_date, and sensors.nodes[].changed
  barca get total pipeline.py --json       # JSON even in a terminal (the default when piped)
  barca get total pipeline.py --pretty     # summary and artifact path for humans (the default in a terminal)
  barca get total pipeline.py -o path      # only the artifact path, one per line (pipe it to xargs cat)
  barca get total pipeline.py -o value     # only the value, pretty-printed (json, parquet, CSV, pickle)
  barca get total pipeline.py -o value --json   # the JSON result with the value in final_output
  barca get total pipeline.py -o url       # a signed HTTPS link to the result in the store (1 hour)
  barca get total pipeline.py -o url --expires 7d   # a link that works for 7 days (the maximum)
  barca get sales pipeline.py -o url --partition region=emea --expires 30m   # one key's link
  barca get sales pipeline.py              # a partitioned target: one path per key
  barca get scored pipeline.py             # with @sink(\"exports/scored/\"): writes the keys that ran as a Hive dataset (barca docs sinks)
  barca get sales pipeline.py --partition region=emea,amer   # only these keys: computed and returned
  barca get margin pipeline.py --partition region=apac   # upstream partitioned assets compute apac only
  barca get sales pipeline.py --partition region=emea --refresh sales   # recompute only that key
  barca get pipeline.py --partition region=emea   # no target: every asset and sensor, for emea only
  barca get pipeline.py --partition region=emea --dry-run   # what runs for emea, which fan-ins are skipped
  barca get share pipeline.py --partition region=emea --with-upstream   # a target below a fan-in: also run the fan-in, over every key it collects
  barca get share pipeline.py --partition region=emea --with-upstream --dry-run   # what that would run, before running it
  barca get share --partition region=emea --with-upstream --server   # the same on a barca server: its cache decides, the run is its own
  barca get scored pipeline.py --batch all       # a backfill: every key that needs to run in one call (batch= nodes only)
  barca get scored pipeline.py --batch 20        # at most 20 keys per call, in key order
  barca get scored pipeline.py --batch none      # one key per call, to find the key that fails
  barca get scored pipeline.py --batch scored=all --batch cleaned=100   # per node; repeatable
  barca get scored pipeline.py --dry-run --batch 20   # \"500 keys in 25 calls (batch=20)\" in the WHY column
  barca get total pipeline.py --agent      # plain progress lines on stderr
  barca get total pipeline.py --env dev    # separate cache and state per environment
  barca list pipeline.py                   # not sure of the name? list assets and tasks first
  BARCA_OUTPUT=json barca get total pipeline.py   # env override for CI; a flag still wins
  barca get total pipeline.py --fields id,status   # JSON with each entry of `steps` trimmed to these keys
  barca get total --server                 # run it on the configured barca server; prints here as a local run
  barca get total --server https://barca.example.com --json   # on that server (barca docs server-mode)
  barca get total --local                  # run in this process: not on this project's barca serve, nothing sent to a configured server
  barca get total pipeline.py --allow-paused   # run it even though it is paused (barca docs incidents)
  barca get daily_report --ledger  # compute locally with a shared store and ledger
  barca get pipeline.py --sinks off --env experiment   # an experiment: every step runs or is read from cache, no @sink is written (barca docs sinks)
  barca get pipeline.py --sinks local:out/experiment   # every @sink is written under out/experiment/ instead of its declared path
  BARCA_SINKS=local:out/experiment barca get pipeline.py   # the same from the environment; the flag wins
  barca get sales --server --queue last --refresh-all   # a backfill that waits its turn behind the server's scheduled runs (barca docs serve-ops)
  barca get validated --server --queue first            # ahead of every waiting run; the server needs [server] queue_first = true (barca docs serve-ops)
  barca get --examples                     # the complete example collection; runs nothing

More: barca docs cache, barca docs partitions, barca docs types, barca docs sinks, barca docs agents";

const RUN_HELP: &str = "\
Examples:
  BARCA_REMOTE=off barca run deploy pipeline.py   # local artifacts and history for this process
  barca run deploy                                     # find the task anywhere in the project and run it
  barca run deploy pipelines/                          # only read files under pipelines/
  barca run deploy pipeline.py                         # task runs; upstream assets come from cache
  barca run deploy pipeline.py --refresh fetch,clean   # re-materialize these and everything downstream of them
  barca run deploy pipeline.py --refresh 'fetch[account=A],fetch[account=C]' # refresh a set; retain full DAG
  barca run deploy pipeline.py --refresh fetch --no-cascade   # re-materialize only fetch; downstream stays cached
  barca run deploy pipeline.py --refresh-all           # re-materialize every upstream asset
  barca run deploy pipeline.py --dry-run --refresh fetch   # preview: which steps run, which are cached
  barca run deploy pipeline.py --dry-run --poll-sensors    # preview with the sensors evaluated now; nothing is recorded
  barca run notify pipeline.py --partition region=emea   # the task's cone, for the emea keys only
  barca run notify pipeline.py --partition region=emea --with-upstream   # also run a fan-in above the task, over every key it collects
  barca run notify --partition region=emea --with-upstream --server   # the same on a barca server
  barca run notify pipeline.py --batch all             # override batch= of the cone's batched nodes for this run
  barca run deploy pipeline.py --json                  # JSON even in a terminal (the default when piped)
  barca run deploy pipeline.py --pretty                # summary for humans (the default in a terminal)
  barca run deploy pipeline.py --fields id,status,reason   # JSON with each entry of `steps` trimmed
  barca run check_a,check_b pipeline.py                # several tasks in one run; shared upstream runs once
  barca run check_a check_b pipeline.py                # the same run: targets separated by spaces
  barca run check_a,check_b pipeline.py --dry-run      # preview the union of both cones
  barca run deploy --server --agent                    # run it on the configured barca server (barca docs server-mode)
  barca run deploy pipeline.py --local                 # run in this process: not on this project's barca serve, nothing posted to a configured server
  barca run deploy pipeline.py --allow-paused          # run it even though it is paused (barca docs incidents)
  barca run deploy --ledger  # compute locally with a shared store and ledger
  barca run deploy pipeline.py --sinks off             # the task and its cone, with no @sink written (barca docs sinks)
  barca run deploy pipeline.py --sinks local:out/experiment   # every @sink of the cone under out/experiment/ instead of its declared path
  barca run deploy --server --queue last               # behind the server's waiting runs, scheduled ones included (barca docs serve-ops)
  barca run hotfix --server --queue first              # ahead of every waiting run; the server needs [server] queue_first = true (barca docs serve-ops)
  barca list pipeline.py                               # not sure of the name? list assets and tasks first

More: barca docs tasks, barca docs cache, barca docs agents";

const GRAPH_HELP: &str = "\
Examples:
  barca graph pipeline.json summary --plan
  barca graph - summary --partition region=emea < pipeline.json
  barca graph pipeline.json summary publish
  barca graph flowers.json --submit=https://barca.example.com  # replace this graph on the server

More: barca docs graph";

const EVALUATE_HELP: &str = "\
Examples:
  barca evaluate validated --given raw_form=@form.json           # what `validated` would be if `raw_form` were this file
  barca evaluate validated risk_score --given raw_form=@form.json --given applicant=@applicant.json   # several targets and values, one evaluation
  barca evaluate threshold_ok --given threshold=0.75             # an inline JSON value
  barca evaluate scored pipeline.py --given rows=@rows.parquet   # a table in the format the node writes; name files to skip discovery
  barca evaluate scored --given rows=@rows.json                  # or its rows as a JSON list of objects
  barca evaluate validated --given raw_form=@form.json --env staging   # use that environment’s scratch space
  barca evaluate validated --given raw_form=@form.json --json    # the output is always JSON; --json and --pretty change nothing
  barca evaluate validated --given raw_form=@form.json --timeout 5   # cancel it and fail (exit 3) when it takes longer than 5 seconds (default: 60)
  barca evaluate validated --given raw_form=@form.json --server http://localhost:8274   # on a server, against its deployed code and results; values are sent as JSON (experimental)
  barca evaluate validated --given raw_form=@form.json --server --queue first   # ahead of every run waiting in the server's queue ([server] queue_first)
  barca evaluate validated --given raw_form=@form.json --local   # on this machine, though a `barca serve` is running in this project

More: barca docs evaluate";

const PLAN_HELP: &str = "\
Examples:
  barca plan                          # the whole project
  barca plan pipeline.py              # phases and steps that would run; nothing executes
  barca plan pipeline.py other.py     # several files form one DAG
  barca plan pipeline.py --partition region=emea   # only the emea keys; skipped fan-ins listed
  barca plan pipeline.py --json       # the same JSON: --json and --pretty are accepted and change nothing

More: barca docs agents";

const DOCTOR_HELP: &str = "\
Examples:
  barca doctor                      # diagnose the discovered project
  barca doctor pipeline.py --json    # structured checks, no steps executed
  barca doctor src/ --env local --pretty   # selected sources and environment
  barca doctor --server                # also the configured server: version, store, load errors, schedules
  barca doctor --server http://127.0.0.1:8274 --json   # a server named here
  barca doctor --local                 # this machine only, even with a server configured

More: barca docs doctor";

const LOGS_HELP: &str = "\
Examples:
  barca logs                            # the most recent run; stderr names which one
  barca logs -f                         # follow the newest running run until it ends
  barca logs 7f30b3e9 --follow --step report   # follow one step of a run
  barca logs --step report              # one step of the most recent run
  barca logs 7f30b3e9 --stream stderr   # only stderr: logging, warnings, tracebacks
  barca logs 7f30b3e9 --timestamps      # each line after its UTC arrival time
  barca logs 7f30b3e9 --pretty          # recorded lines, without progress messages
  barca logs 7f30b3e9 --step report --pretty   # one function name or exact node id
  barca logs 7f30b3e9 --json            # [{node_id, stream, ts, line}] in recorded order
  barca logs 7f30b3e9 --env dev         # read another environment's local history
  barca logs --server -f                # follow the newest running run on the server
  barca logs 7f30b3e9 --local           # this machine's records, despite a configured server

More: barca docs logs";

const HISTORY_HELP: &str = "\
Examples:
  barca history                # last 10 in a terminal, every run as JSON when piped
  barca history -l 25          # last 25
  barca history --all          # every recorded run
  barca history --reconcile RUN_ID --json   # record a verified-stopped run as interrupted
  barca history --reconcile all             # every running row whose owner is not seen alive
  barca history --json         # {runs: [...], total, truncated, hint?}, even in a terminal
  barca history --pretty       # the table, even when piped
  barca history --fields run_id,status,elapsed_seconds,attempts   # JSON with only these keys per run
  barca history --fields run_id,triggered_by,scheduled_at   # what started each run (manual, api, schedule, client)
  barca history --fields run_id,job,status   # what each run was for: `all` or its resolved node ids
  barca history --env dev      # runs recorded in another environment
  barca history --server -l 20 # the runs of the configured barca server (barca docs server-mode)
  barca history --local        # this machine's runs, even with a server configured
  barca history --status failed            # failed runs only, each with its failing step and error
  barca history --status failed,interrupted --since 24h   # what went wrong in the last day
  barca history --target clean             # runs whose target or job is clean
  barca history --triggered-by schedule    # runs started by a cron tick (manual, api, schedule, client)
  barca history --triggered-by evaluation --server   # a server's evaluations (barca evaluate), which no other list shows
  barca history --not-triggered-by schedule   # every run but the schedule's, also the ones that recorded no trigger
  barca history --status not_successful --not-triggered-by schedule   # what went wrong in the runs someone started
  barca history --search daily_report      # runs whose run id, target or job contains the text
  barca history --since 2026-10-22T08:00:00Z --until 2026-10-22T09:00:00Z   # the runs started in one hour
  barca history --status running           # runs in progress, each with the nodes it is executing now
  barca history --status running --json --fields run_id,now   # {running: [...], queued, keys, groups, line} per run
  barca history --activity                 # the last 24 hours, hour by hour: runs by status and by trigger, median time, leading failure
  barca history --activity --json          # {activity: {since, until, hours: [...], total, excluded, summary}}
  barca history --activity --not-triggered-by schedule --server   # a server's activity without its schedule's runs, and what that left out
  barca history --activity --status not_successful --search daily_report   # when the runs of one target went wrong
  barca history --since 2026-10-22T08:00:00Z --json   # runs started at or after a time
  barca history 7f30b3e9       # one run: its steps, attempts, artifacts, errors and tracebacks
  barca history 7f30b3e9 --json   # {run, steps: [...], steps_page: {total, truncated}, hint?}
  barca history 7f30b3e9 --limit 50   # one run's first 50 recorded steps (failed steps always listed)
  barca history 7f30b3e9 --all --json # every step the run recorded
  barca history --status failed --json --fields run_id,failed_node,error   # why each run failed
  barca history 7f30b3e9 --keys          # every step and partition key: computed or cached, run hash, artifact
  barca history 7f30b3e9 --keys --json   # one object per line: {type: run}, then {type: key, ...} per key and {type: node, ...} per node
  barca history 7f30b3e9 --keys --node scored --json   # one node's keys: which result each resolved to in that run

More: barca docs agents, barca docs cache";

const GC_HELP: &str = "\
Examples:
  barca gc --dry-run              # what would be evicted, per tier, and what it leaves
  barca gc                        # evict now, down to 80% of [cache] max_size
  barca gc --max-size 5GB         # a one-off tighter budget
  barca gc --max-size off         # only leftovers and superseded results, all of them
  barca gc --json                 # {size_bytes, limit_bytes, after_bytes, tiers, evicted, ...}
  barca gc --dry-run --json       # changes nothing; `metadata` is what each metadata DB is made of, by table
  barca gc --env dev              # only the dev environment's results (leftovers are shared)
  barca gc --env prod --json      # with a configured store: pack confirmed local copies
  barca gc --local                # evict in this process, not in a barca serve running in this project
  barca gc --server http://barca.internal:8274   # a server evicts its own cache (POST /gc)

More: barca docs cache (\"Disk use\")";

const STATS_HELP: &str = "\
Examples:
  barca stats total                         # find `total` anywhere in the project
  barca stats total pipeline.py             # timing and peak memory (RSS) percentiles, re-executions
  barca stats total pipeline.py --json      # {id, total_runs, cache_hit_rate, ..., recent_runs}, even in a terminal
  barca stats total pipeline.py --pretty    # the text report, even when piped
  barca stats total pipeline.py --fields status,error_message   # JSON; trims recent_runs entries
  barca stats total --fields run_id,elapsed_seconds,max_rss_bytes   # each recent run's id, time and peak memory
  barca stats total --server                # timings recorded on the configured barca server
  barca stats total --local                 # timings recorded on this machine, even with a server configured

More: barca docs cache";

const PIN_HELP: &str = "\
Examples:
  barca pin orders --versions                  # recent successful materializations to choose from
  barca pin orders --previous                  # roll back to the version before the latest
  barca pin orders --run-hash 3f9a1c --reason \"bad feed on 11-07\"   # pin one version (a hash prefix)
  barca pin orders pipeline.py --previous --json   # {node_id, pin, version, replaced}
  barca pin                                    # every pinned asset
  barca pin --json                             # {pins: [...]}
  barca pin 'orders[region=emea]' --from-file fixed.json --reason \"bad key\"
  barca pin orders --versions --limit 5 --json # {node_id, pinnable, pin, versions}
  barca pin orders --previous --server         # pin on the configured barca server
  barca pin orders --from-file fixed.parquet --reason \"hand-corrected feed\"   # override with your data

More: barca docs pins";

const UNPIN_HELP: &str = "\
Examples:
  barca unpin orders                  # the next run decides orders as before
  barca unpin orders pipeline.py --json   # {node_id, removed}
  barca unpin orders --server         # unpin on the configured barca server

More: barca docs pins";

const SERVE_HELP: &str = "\
Examples:
  BARCA_REMOTE=off barca serve pipeline.py   # local artifacts and history
  BARCA_LOG=json barca serve pipeline.py     # each line a JSON object on stdout, with run_id and node
  BARCA_TELEMETRY=datadog barca serve pipeline.py   # a trace per run; barca.serve.up via DogStatsD
  barca serve                                # every file in the project; a file added later is read only for nodes a loaded file names
  barca serve pipeline.py                    # HTTP API on 127.0.0.1:8274 plus the scheduler
  barca serve pipeline.py --port 8400        # custom port
  barca serve pipeline.py --host 0.0.0.0     # all interfaces (containers, VMs); the API has no auth
  barca serve pipeline.py --watch            # dev: re-parse the DAG when files change
  barca serve pipeline.py --no-schedule      # API only; Schedule(...) nodes do not fire
  barca serve pipeline.py --timezone utc     # evaluate cron in UTC (default: local)
  barca serve pipeline.py --timezone America/New_York   # an IANA zone name
  barca serve pipeline.py --read-only        # inspect only: no runs, no scheduler, DB never written
  barca serve pipeline.py --drain-timeout 120   # on SIGTERM, give runs in flight 2 minutes
  barca serve pipeline.py --max-runs 2       # at most 2 runs at once; the others wait in the queue
  barca serve pipeline.py --capacity 4       # the weight= of every run's running steps adds up to at most 4
  barca serve pipeline.py --run-timeout 3600 # stop a run that takes longer than an hour
  barca serve pipeline.py --run-timeout 0    # no run timeout (the default)
  barca serve pipeline.py --env prod         # .barca/envs/prod/metadata.db, named on the startup line

More: barca docs scheduling";

const CANCEL_HELP: &str = "Examples:
  barca cancel RUN_ID --server --json

More: barca docs server-mode";

const QUEUE_HELP: &str = "\
Examples:
  barca queue --server                 # the configured server's run queue: running and queued runs
  barca queue --server http://barca.internal:8274 --json  # {paused, paused_at, draining, max_runs, running, queued}
  barca queue pause --server           # queued runs wait (runs in flight go on); kept across restarts
  barca queue resume --server          # queued runs start again, in order
  barca queue                          # the server in BARCA_SERVER or [server] url

More: barca docs scheduling";

const PAUSE_HELP: &str = "\
Examples:
  barca pause sink=out.json --server      # pin this destination while its asset keeps computing
  barca pause '*' --server                 # hold the whole graph; get returns existing assets
  barca pause clean --server               # scheduled runs skip clean until it is resumed
  barca pause clean --downstream --server  # clean and everything below it
  barca pause pipeline.py --server         # every node of the file
  barca pause clean --downstream --dry-run --server --json   # pauses nothing: covers: {targets, downstream, schedules: [{id, relation}]}
  barca pause --server --json              # {total, paused: [{id, paused_at, via}], schedules: [{id, paused_at, until}]}
  barca pause --schedule nightly --server  # the schedule of `nightly` does not fire until resumed
  barca pause --schedule nightly --until 2h --server   # resumes by itself in two hours
  barca pause --schedule nightly --until 2026-10-21T06:00:00Z --server --json   # the schedule's entry: {id, cron, paused, paused_until, next_fire, ...}
  barca get clean --allow-paused --server  # run a paused node by hand anyway

More: barca docs incidents";

const RESUME_HELP: &str = "\
Examples:
  barca resume clean --server               # the next tick computes clean again
  barca resume clean --downstream --server  # clean, and the nodes below it that its pause holds
  barca resume pipeline.py --server         # every node of the file
  barca resume --all --server --json        # {removed, total, paused, schedules}
  barca resume --schedule nightly --server  # the schedule fires again from its next tick
  barca resume --schedule nightly --server --json   # the schedule's entry: {id, cron, paused: false, next_fire, ...}

More: barca docs incidents";

const LIST_HELP: &str = "\
Examples:
  barca list                         # project nodes (human table: at most 100)
  barca list pipelines/              # only files under pipelines/ (trailing / marks a directory)
  barca list .                       # the current directory and below
  barca list pipeline.py             # nodes, including qualified/aliased Barca decorators
  barca list pipeline.py --json      # {nodes: [{id, kind, freshness, schedule?, inputs, env, next_fire?}], total, truncated, root}
  barca list pipeline.py --groups --json  # organizational groups, separate from executable nodes
  barca list pipeline.py --pretty    # the table, even when piped
  barca list pipeline.py --fields id,inputs   # JSON with only these keys per node
  barca list big.py --limit 20       # first 20 nodes (topological order)
  barca list big.py --all            # every node in the human table (default: at most 100)
  barca list a.py b.py               # several files form one DAG
  barca list --server --json         # the nodes deployed on the configured barca server

More: barca docs assets, barca docs agents";

const STATUS_HELP: &str = "\
Examples:
  barca status                             # every node in the project
  barca status pipeline.py                 # table in a terminal (JSON when piped): kind, cache state, last run, shape
  barca status total pipeline.py           # only `total` and its upstream cone
  barca status total,orders pipeline.py    # several targets: the union of their cones
  barca status pipeline.py --json          # {target, targets, nodes, summary, as_of, rollup, total, truncated, root}, even in a terminal
  barca status pipeline.py --pretty        # the table, even when piped
  barca status pipeline.py --fields id,cache   # JSON with only these keys per node
  barca status scored pipeline.py --json   # partitions.changed: why each missing key will run
  barca status big.py --limit 20           # first 20 nodes; the summary counts all
  barca status total pipeline.py --json --sample 5   # add up to 5 sample rows per json/parquet/CSV artifact
  barca status pipeline.py --env dev       # state recorded in another environment
  barca status total --server              # cache state on the configured barca server
  barca status total --json                # with a server configured: its ledger, plus `local` per node
  barca status total --local               # this machine's own state, even with a server configured
  barca status --cause overdue             # nodes whose ticks did not leave them fresh
  barca status --health behind             # nodes classified behind
  barca status --root failure:pipeline.py:source  # nodes held by this failure
  barca status --problems                  # only nodes that need attention: not cached, a failed run, a paused or failing schedule
  barca status --state stale,never_run     # only nodes in these cache states; the summary still counts every node
  barca status --problems --server         # what needs attention on the configured server
  barca status --rollup --now --server     # evaluate the deployed graph at the current second
  barca status --rollup                    # counts by cause per group and file, then what holds the nodes that are not fresh and what clears each
  barca status --rollup --json             # {as_of, entries, roots, data_coverage}: what GET /state/rollup answers
  barca status --json --fields id,health,cause,root,gap_seconds   # why each node is not fresh, and what explains it
  barca status total --rollup --server     # the rollup of `total` and its upstream cone on the configured server
  barca status scored --keys               # every key of a partitioned node: state, last attempt, rows, error
  barca status scored --keys --state failed,blocked --json   # {id, known, dimensions, counts, errors, keys, total, truncated, offset, needs_run, selection}
  barca status scored --keys --limit 20    # the first 20 keys; a note says how many there are
  barca status scored --keys --limit 20 --offset 20   # the next 20
  barca status scored --keys --needs-run   # only the keys a run computes: failed, blocked, stale, never run
  barca status scored --keys --value region=apac,emea   # only these values of a dimension; repeat for another
  barca status scored --keys --range day=2026-01-01..2026-01-31   # a stretch of a dimension, in its order
  barca status scored --keys --state failed --error 0   # the failed keys of the most common error
  barca status scored --keys --match 2026-03   # keys that contain the text
  barca status scored --keys --sort attempted --limit 10   # the 10 keys attempted last
  barca status scored --overview           # counts, what is wrong and where, and the grid's rows
  barca status scored --overview --json    # {id, chain, known, dimensions, counts, needs_run, errors, issues, along, rows, ...}
  barca status scored --grid               # every key's state, one character each, a row per value of the shorter dimensions
  barca status scored --grid --json        # the whole grid in columns: what GET /assets/{name}/partitions/grid answers
  barca status scored --key region=apac    # one key: its state along its chain, its attempts, what it wrote and read
  barca status scored --key day=2026-01-01,region=apac --sample 5 --json   # what GET /assets/{name}/partitions/key answers
  barca status scored --keys --state failed --server   # the same list from the configured server

More: barca docs status, barca docs partitions, barca docs agents";

const SQL_HELP: &str = "\
Examples:
  barca sql \"select * from revenue\"                       # one view per asset, using its declared name or function fallback
  barca sql \"select region, sum(amount) from orders group by 1\"   # any DuckDB SQL over cached results
  barca sql \"select * from orders o join revenue r using (region)\" # join assets
  barca sql \"select * from weekly where partition = 'week=w1'\"   # partitioned: one view, a partition column
  barca sql \"select status from validate\"                  # a task's last result is a view too
  barca sql \"select * from orders\" pipeline.py              # only nodes in this file become views
  barca sql \"select * from orders\" --limit 20               # first 20 rows (default: at most 100)
  barca sql \"select * from orders\" --all                    # every row
  barca sql \"select * from orders\" --json                   # {columns, rows, total, truncated, hint?}
  barca sql \"select * from orders\" --env dev                # results cached in another environment
  barca sql -f queries.sql                                  # every statement of a file, in order, in one DuckDB
  barca sql -f queries.sql --json                           # {statements: [{statement, columns, rows, ...}], statements_total, failed, error}
  barca sql -f queries.sql pipeline.py --limit 20           # with -f every positional is a Python file; --limit is per statement
  barca sql -f - --json < queries.sql                       # the statements from stdin
  barca sql \"select target, status, elapsed_seconds from barca.runs where status = 'failed' order by started_at desc limit 10\"
  barca sql \"select node_id, elapsed_seconds, size_bytes from barca.materializations order by created_at desc\"
  barca sql \"select name, state, reason from barca.nodes where state <> 'cached'\"
  barca sql \"select sum(gap_seconds) as gap, count(*) filter (where cause is not null and expected_fresh_at is null) as unbounded from barca.nodes\"   # the freshness gap as one number
  barca sql \"select root_kind, root_node, count(*) as nodes, sum(gap_seconds) as gap from barca.nodes where root_id is not null group by all order by nodes desc\"   # what holds the nodes that are not fresh
  barca sql \"select id, interval_seconds, typical_queue_wait_seconds from barca.schedules where queue_bound\"   # schedules whose ticks wait for a run slot
  barca sql \"select scheduled_at, action, run_status, failed, not_reached from barca.ticks order by scheduled_at desc limit 20\"   # what the last ticks did
  barca sql \"select node_id, b.artifact as before, a.artifact as after from barca.resolutions b join barca.resolutions a using (node_id) where b.run_id = '5e83c4e99b20' and a.run_id = '5e83f00377f8' and a.run_hash is distinct from b.run_hash\"   # two runs compared by the result each step and key read, cached ones included; the table holds the runs named as strings
  barca sql \"select * from revenue\" --local                # this machine's results, not a configured server's
  barca sql \"select * from revenue\" --server https://barca.example.com   # views resolved by that server
  barca sql \"select status, count(*) from barca.runs group by all\" --server https://barca.example.com   # barca's tables alone: the server answers

More: barca docs sql";

const STATE_HELP: &str = "\
Examples:
  barca state backups                  # the metadata backups, local and in the store, newest first
  barca state backups --json           # {backups: [{index, name, where, size_bytes, run_id, rows, ...}], local_dir, store}
  barca state restore                  # put this machine's newest backup back in place of .barca/metadata.db
  barca state restore --from 1         # the newest, whichever machine took it
  barca state restore --from 3         # the third newest (the index in barca state backups)
  barca state restore --from 2026-10-14T18-02-11.482Z-3f9a1c2e.db  # one backup, by name
  barca state backups --env dev        # another environment's backups
  barca state reset --yes              # start over with an empty database (the old one is kept aside)

More: barca docs remote";

const STATE_BACKUPS_HELP: &str = "\
Examples:
  barca state backups                  # table in a terminal, JSON when piped
  barca state backups --json           # {backups, local_dir, store, store_error?}
  barca state backups --pretty         # the table, even when piped
  barca state backups --env dev        # another environment's backups

More: barca docs remote";

const STATE_RESTORE_HELP: &str = "\
Examples:
  barca state restore                  # this machine's newest backup (the newest if it has none)
  barca state restore --from 1         # the newest, whichever machine took it
  barca state restore --from 2         # the second newest
  barca state restore --from 2026-10-14T18-02-11.482Z-3f9a1c2e  # by name, .db optional
  barca state restore --json           # {restored, from, source, pre_restore, rows, run_id, host, project}
  barca state restore --from .barca/metadata.db.reset-2026-10-20T18-02-11.482Z  # a file barca state reset moved aside

More: barca docs remote";

const STATE_RESET_HELP: &str = "\
Examples:
  barca state reset                    # asks first in a terminal
  barca state reset --yes              # no question (scripts, agents)
  barca state reset --yes --json       # {database, moved_to, moved, undo}
  barca state reset --yes --env dev    # another environment's database

More: barca docs remote";

const DOCS_HELP: &str = "\
Examples:
  barca docs                    # topic index with one-line summaries
  barca docs types              # one topic as markdown
  barca docs examples/duckdb    # a runnable example pipeline
  barca docs skill              # the agent skill (SKILL.md, with frontmatter): save it to install
  barca docs --all              # the whole manual in one stream (paste into context)
  barca docs --json             # topic index as JSON
  barca docs cache --json       # one topic as JSON {name, summary, content}
  barca docs --fields name      # JSON index with only topic names
  barca docs cache --pretty     # markdown, the default even when piped

More: barca docs";

#[derive(Parser)]
#[command(
    defer = true,
    name = "barca",
    about = "Run Python tasks and cache assets, locally or on a server.",
    disable_help_flag = true,
    // Listed last on every command, however many flags it has: without an order of their own
    // they sort among a command's later flags once it has more than about twenty.
    arg = clap::Arg::new("help").short('h').long("help").global(true).display_order(900)
        .action(clap::ArgAction::HelpShort).help("Show concise command help"),
    arg = clap::Arg::new("examples").long("examples").global(true).display_order(901)
        .action(clap::ArgAction::HelpLong).help("Show all command examples without running anything"),
    help_template = ROOT_HELP,
    after_help = TOP_HELP,
    after_long_help = TOP_HELP,
    version
)]
pub(crate) enum Cli {
    /// Manage project authentication on the deployed host
    #[command(
        after_help = "Examples:\n  barca tokens bootstrap    # print a one-use bootstrap code",
        after_long_help = "Examples:\n  barca tokens bootstrap    # print a one-use bootstrap code"
    )]
    Tokens {
        #[command(subcommand)]
        command: TokenCommand,
    },

    /// Get assets; reuse unchanged results and print their artifact paths
    ///
    /// If the first positional arg ends in .py, all args are treated as files
    /// (no target — gets every asset and sensor; tasks are skipped, use `barca run` for
    /// them). Otherwise, the args before the first file are targets (one or several,
    /// separated by spaces or commas: `a b` or `a,b`) and the rest are files.
    ///
    /// Each completed step writes a fully materialized artifact (never a lazy in-memory
    /// handle). If one computation should produce several cacheable outputs, define
    /// multiple assets or split the work inside a single step before returning.
    #[command(after_help = quick_help("get", GET_HELP), after_long_help = GET_HELP, long_about = None)]
    Get {
        /// Compute here using the configured server's shared ledger (experimental)
        #[arg(long, conflicts_with_all = ["local", "server"])]
        ledger: bool,
        /// Read completed results without execution; local excludes every store call
        #[arg(long, num_args = 0..=1, default_missing_value = "store", require_equals = true, value_parser = ["store", "local"], conflicts_with_all = ["refresh", "refresh_all", "no_cascade", "dry_run", "batch", "queue", "allow_paused", "sinks"])]
        cached_only: Option<String>,
        /// [TARGET ...] [file.py|dir/ ...] — both optional; several targets are separated by
        /// spaces or commas (`a b` or `a,b`); no target gets every asset
        /// and sensor; no files reads the whole project (`barca docs discovery`)
        #[arg(help = "Target(s), then optional files/directories; omit files to discover the project", long_help = None)]
        args: Vec<String>,
        /// What to print: artifact paths (the default), values, or signed URLs. Alone,
        /// -o path|value|url prints only that; with --json, it chooses what `final_output` holds
        #[arg(short, long)]
        #[arg(help = "Choose the result output mode (see possible values)", long_help = None)]
        output: Option<GetOutput>,
        /// With -o url: how long the links work, as 30m, 12h, 7d or seconds (default 1h, at
        /// most 7d). Experimental
        #[arg(long, value_name = "DURATION")]
        #[arg(help = "Signed URL lifetime: 30m, 12h, 7d or seconds (default: 1h; maximum: 7d)", long_help = None)]
        expires: Option<String>,
        #[command(flatten)]
        format: FormatFlags,
        /// Select partition keys across the cone: `region=emea,amer`, or a JSON object for
        /// compound keys (`{"region": "emea", "day": "2026-10-14"}`), or a JSON array of exact
        /// key objects. Every partitioned node
        /// with a named dimension computes only those keys (--refresh too); a fan-in over them
        /// is skipped. Works without a target
        #[arg(long, value_name = "KEY=VALUE[,VALUE]|JSON")]
        #[arg(help = "Select keys: dimension values or JSON exact-key list; collect() fan-ins are skipped", long_help = None)]
        partition: Option<String>,
        /// With --partition and a target: let the run execute steps outside the selection that
        /// the selected keys read whole (a `collect()` fan-in above the target, every key of
        /// what it collects). Without it those steps must all be cache hits. A usage error
        /// without a target. With --server the server applies it. Experimental
        #[arg(long, requires = "partition")]
        #[arg(help = "With --partition and a target: also run what the selected keys read whole (a fan-in above the target). Experimental", long_help = None)]
        with_upstream: bool,
        /// Override `batch=` for this run: `none` (one key per call), `all` or a whole number,
        /// for every node that declares `batch=`; `NODE=V` (repeatable) for one node only.
        /// Nodes without `batch=` are never batched. Experimental
        #[arg(long, value_name = "[NODE=]none|all|N")]
        #[arg(help = "Override declared batching: none, all, N or NODE=N (experimental)", long_help = None)]
        batch: Vec<String>,
        /// Assets to force re-materialize, as ONE comma-separated list (`--refresh a,b`, not
        /// `--refresh a b`); the target itself may be named. Every asset downstream of them in
        /// the target's cone re-materializes too (see --no-cascade)
        #[arg(long, value_delimiter = ',', conflicts_with = "refresh_all")]
        #[arg(help = "Recompute assets or selected keys and their dependents: --refresh a,b", long_help = None)]
        refresh: Option<Vec<String>>,
        /// With --refresh: re-materialize only the named assets, not what is downstream of
        /// them. Cached downstream assets then do not reflect the refresh; barca warns
        #[arg(long, requires = "refresh")]
        #[arg(help = "Refresh only named assets; cached downstream results may be outdated", long_help = None)]
        no_cascade: bool,
        /// Force re-materialize EVERY asset in the target's cone (nothing comes from cache)
        #[arg(long)]
        #[arg(help = "Recompute every asset needed by the target", long_help = None)]
        refresh_all: bool,
        /// Show what this command would do (each step cached or will-run, and why) without
        /// executing steps or recording a run
        #[arg(long)]
        #[arg(help = "Preview cached and planned work; execute nothing and record no run", long_help = None)]
        dry_run: bool,
        /// With --dry-run: evaluate the sensors first (their functions run, on workers, as a
        /// real run's do) and predict with what they return instead of their last recorded
        /// values. Nothing is recorded. A usage error on a server. Experimental
        #[arg(long, requires = "dry_run")]
        #[arg(help = "With --dry-run: run the sensors and predict with their values; record nothing (experimental)", long_help = None)]
        poll_sensors: bool,
        /// Agent-friendly output: plain structured progress lines instead of visual progress bar
        #[arg(long)]
        #[arg(help = "Print plain structured progress on stderr", long_help = None)]
        agent: bool,
        /// Keep only these keys (comma-separated) on each entry of `steps` in the JSON output.
        /// Implies --json; not valid with --pretty or -o pretty. An unknown key is a usage error
        /// listing the valid ones
        #[arg(long, value_delimiter = ',', value_parser = PossibleValuesParser::new(bounded::STEP_FIELDS))]
        #[arg(help = "Select JSON fields as a comma-separated list; implies --json", long_help = None)]
        fields: Option<Vec<String>>,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        /// Where this run writes its `@sink`s: `off` (nowhere), `local:<dir>` (under that
        /// directory, at a path made from each declared one) or `declared`. No sink writes
        /// its declared destination unless it is `declared`. Before BARCA_SINKS and `sinks`
        /// under `[env.<name>]` in barca.toml. A usage error when the command runs on a
        /// server whose own mode is another. Experimental
        #[arg(long, value_name = "off|local:<dir>|declared")]
        #[arg(help = "Write no @sink (off) or all under a directory (local:<dir>) (experimental)", long_help = None)]
        sinks: Option<String>,
        /// Run a target that is paused (`barca pause`); without it, naming a paused node is a
        /// usage error. Experimental
        #[arg(long)]
        #[arg(help = "Run a target even though it is paused (experimental)", long_help = None)]
        allow_paused: bool,
        /// Where the run joins a server's run queue: `next` (the default) ahead of waiting
        /// scheduled runs, `last` behind every waiting run and at scheduled priority, `first`
        /// ahead of every waiting run (refused unless the server sets `[server] queue_first`).
        /// A usage error when the command runs on this machine. Experimental
        #[arg(long, value_enum, value_name = "PLACE")]
        #[arg(help = "On a server, join its run queue `next` (default), `last` (behind scheduled runs) or `first` (ahead of all, if the server allows it) (experimental)", long_help = None)]
        queue: Option<QueueArg>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Run a task and its dependencies; the task runs every time
    ///
    /// The task always re-runs. Upstream assets are served from cache when fresh
    /// (same as `barca get`). Use `--refresh` to force re-materialize specific
    /// upstream assets, or `--refresh-all` to refresh the entire upstream cone.
    #[command(after_help = quick_help("run", RUN_HELP), after_long_help = RUN_HELP, long_about = None)]
    Run {
        /// Compute here using the configured server's shared ledger (experimental)
        #[arg(long, conflicts_with_all = ["local", "server"])]
        ledger: bool,
        /// TARGET [TARGET ...] [file.py|dir/ ...] — one or more targets, separated by spaces or
        /// commas (`a b` or `a,b`); no files reads the whole project (`barca docs discovery`)
        #[arg(required = true)]
        #[arg(help = "Target(s), then optional files/directories; omit files to discover the project", long_help = None)]
        args: Vec<String>,
        /// Upstream assets to force re-materialize, as ONE comma-separated list
        /// (`--refresh a,b`, not `--refresh a b`). Every asset downstream of them in the
        /// task's cone re-materializes too (see --no-cascade)
        #[arg(long, value_delimiter = ',', conflicts_with = "refresh_all")]
        #[arg(help = "Recompute assets or selected keys and their dependents: --refresh a,b", long_help = None)]
        refresh: Option<Vec<String>>,
        /// With --refresh: re-materialize only the named assets, not what is downstream of
        /// them. Cached downstream assets then do not reflect the refresh; barca warns
        #[arg(long, requires = "refresh")]
        #[arg(help = "Refresh only named assets; cached downstream results may be outdated", long_help = None)]
        no_cascade: bool,
        /// Force re-materialize EVERY asset in the task's cone (nothing comes from cache)
        #[arg(long)]
        #[arg(help = "Recompute every asset needed by the target", long_help = None)]
        refresh_all: bool,
        /// Select partition keys across the task's cone, as for `barca get --partition`: every
        /// partitioned node with a named dimension computes only those keys
        #[arg(long, value_name = "KEY=VALUE[,VALUE]|JSON")]
        #[arg(help = "Select keys: dimension values or JSON exact-key list; collect() fan-ins are skipped", long_help = None)]
        partition: Option<String>,
        /// With --partition and a target: let the run execute steps outside the selection that
        /// the selected keys read whole (a `collect()` fan-in above the target, every key of
        /// what it collects). Without it those steps must all be cache hits. With --server the
        /// server applies it. Experimental
        #[arg(long, requires = "partition")]
        #[arg(help = "With --partition: also run what the selected keys read whole (a fan-in above the target). Experimental", long_help = None)]
        with_upstream: bool,
        /// Override `batch=` for this run, as for `barca get --batch`. Experimental
        #[arg(long, value_name = "[NODE=]none|all|N")]
        #[arg(help = "Override declared batching: none, all, N or NODE=N (experimental)", long_help = None)]
        batch: Vec<String>,
        /// Show what this command would do (each step cached or will-run, and why) without
        /// executing steps or recording a run
        #[arg(long)]
        #[arg(help = "Preview cached and planned work; execute nothing and record no run", long_help = None)]
        dry_run: bool,
        /// With --dry-run: evaluate the sensors first (their functions run, on workers, as a
        /// real run's do) and predict with what they return instead of their last recorded
        /// values. Nothing is recorded. A usage error on a server. Experimental
        #[arg(long, requires = "dry_run")]
        #[arg(help = "With --dry-run: run the sensors and predict with their values; record nothing (experimental)", long_help = None)]
        poll_sensors: bool,
        /// Output format (kept for compatibility; --json / --pretty are the canonical spelling)
        #[arg(short, long, conflicts_with_all = ["json", "pretty"])]
        #[arg(help = "Choose the result output mode (see possible values)", long_help = None)]
        output: Option<OutputMode>,
        #[command(flatten)]
        format: FormatFlags,
        /// Agent-friendly output: plain structured progress lines instead of visual progress bar
        #[arg(long)]
        #[arg(help = "Print plain structured progress on stderr", long_help = None)]
        agent: bool,
        /// Keep only these keys (comma-separated) on each entry of `steps` in the JSON output.
        /// Not valid with -o value/pretty. An unknown key is a usage error listing the valid ones
        #[arg(long, value_delimiter = ',', value_parser = PossibleValuesParser::new(bounded::STEP_FIELDS))]
        #[arg(help = "Select JSON fields as a comma-separated list; implies --json", long_help = None)]
        fields: Option<Vec<String>>,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        /// Where this run writes its `@sink`s: `off` (nowhere), `local:<dir>` (under that
        /// directory, at a path made from each declared one) or `declared`. No sink writes
        /// its declared destination unless it is `declared`. Before BARCA_SINKS and `sinks`
        /// under `[env.<name>]` in barca.toml. A usage error when the command runs on a
        /// server whose own mode is another. Experimental
        #[arg(long, value_name = "off|local:<dir>|declared")]
        #[arg(help = "Write no @sink (off) or all under a directory (local:<dir>) (experimental)", long_help = None)]
        sinks: Option<String>,
        /// Run a target that is paused (`barca pause`); without it, naming a paused node is a
        /// usage error. Experimental
        #[arg(long)]
        #[arg(help = "Run a target even though it is paused (experimental)", long_help = None)]
        allow_paused: bool,
        /// Where the run joins a server's run queue: `next` (the default) ahead of waiting
        /// scheduled runs, `last` behind every waiting run and at scheduled priority, `first`
        /// ahead of every waiting run (refused unless the server sets `[server] queue_first`).
        /// A usage error when the command runs on this machine. Experimental
        #[arg(long, value_enum, value_name = "PLACE")]
        #[arg(help = "On a server, join its run queue `next` (default), `last` (behind scheduled runs) or `first` (ahead of all, if the server allows it) (experimental)", long_help = None)]
        queue: Option<QueueArg>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Return what assets would be for values given in place of other assets (experimental)
    ///
    /// Each `--given NODE=VALUE` replaces a node's output for this command only. The assets
    /// that read a given value on the way to a target are computed; every other input must
    /// be supplied explicitly. Nothing is recorded in the project:
    /// results are kept in a scratch directory.
    #[command(after_help = quick_help("evaluate", EVALUATE_HELP), after_long_help = EVALUATE_HELP, long_about = None)]
    Evaluate {
        /// TARGET... [file.py|dir/ ...] — one or more assets, separated by spaces or commas,
        /// then optional files; no files reads the whole project (`barca docs discovery`)
        #[arg(help = "Target asset(s), then optional files/directories; omit files to discover the project", long_help = None)]
        args: Vec<String>,
        /// A value for a node, in place of its output: `NODE=@file` reads a `.json`, `.parquet`
        /// or `.csv` file, `NODE=<json>` is an inline JSON value. A table may be given as a
        /// JSON list of row objects. Repeat it for several nodes
        #[arg(long, value_name = "NODE=VALUE", required = true)]
        #[arg(help = "Supply each input as @file (.json, .parquet, .csv) or inline JSON; repeatable", long_help = None)]
        given: Vec<String>,
        /// Accepted for symmetry with the other commands: the output is always JSON
        #[arg(long)]
        json: bool,
        /// Accepted for symmetry with the other commands: the output is always pretty-printed
        /// JSON (there is no table form)
        #[arg(long)]
        pretty: bool,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Read the other inputs from this environment's results", long_help = None)]
        env: Option<String>,
        /// How long the evaluation may take, in seconds (a fraction is allowed; at most
        /// 86400). Past it the evaluation is cancelled and the command fails (exit 3). On a
        /// server the time it waits in the run queue counts
        #[arg(long, value_name = "SECONDS")]
        #[arg(help = "Cancel the evaluation and fail (exit 3) after this many seconds (default: 60)", long_help = None)]
        timeout: Option<f64>,
        /// Where the evaluation joins a server's run queue: `next` (the default) or `first`,
        /// ahead of every waiting run (refused unless the server sets `[server] queue_first`).
        /// `last` is refused: an evaluation is waited for. A usage error when the command
        /// runs on this machine
        #[arg(long, value_enum, value_name = "PLACE")]
        #[arg(help = "On a server, join its run queue `next` (default) or `first` (if the server allows it); `last` is refused", long_help = None)]
        queue: Option<QueueArg>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Plan, run or submit a graph document (experimental)
    #[command(after_help = quick_help("graph", GRAPH_HELP), after_long_help = GRAPH_HELP, long_about = None)]
    Graph {
        /// JSON graph file, or - to read stdin
        #[arg(value_name = "SOURCE")]
        source: PathBuf,
        /// Target node IDs or unambiguous names
        #[arg(required_unless_present = "submit", value_name = "TARGET")]
        targets: Vec<String>,
        /// Replace a submitted graph on a server (configured or named URL), without running it
        #[arg(long, value_name="URL", require_equals=true, num_args=0..=1, default_missing_value="", conflicts_with_all=["targets","plan","partition"])]
        submit: Option<String>,
        /// Select partition keys in the target cones
        #[arg(long, value_name = "KEY=VALUE[,VALUE]|JSON")]
        partition: Option<String>,
        /// Print the execution plan without running or recording anything
        #[arg(long)]
        plan: bool,
    },
    /// Parse source files and emit the execution plan as JSON
    #[command(after_help = quick_help("plan", PLAN_HELP), after_long_help = PLAN_HELP, long_about = None)]
    Plan {
        /// Python files or directories to read (default: every .py file under the project root that imports barca; see `barca docs discovery`)
        #[arg(help = "Python files or directories; default: discover the project", long_help = None)]
        files: Vec<PathBuf>,
        /// Plan only these partition keys, as `barca get --partition` does: narrowed nodes keep
        /// the selected keys, and fan-ins over them are left out (listed in partition_selection)
        #[arg(long, value_name = "KEY=VALUE[,VALUE]|JSON")]
        #[arg(help = "Select keys: dimension values or JSON exact-key list; collect() fan-ins are skipped", long_help = None)]
        partition: Option<String>,
        /// Accepted for symmetry with the other commands: the plan is always pretty-printed
        /// JSON, so this changes nothing
        #[arg(long)]
        json: bool,
        /// Accepted for symmetry with the other commands: the plan is always pretty-printed
        /// JSON, so this changes nothing (there is no table form)
        #[arg(long)]
        pretty: bool,
    },
    /// Diagnose project prerequisites without running pipeline steps
    #[command(after_help = quick_help("doctor", DOCTOR_HELP), after_long_help = DOCTOR_HELP, long_about = None)]
    Doctor {
        /// Python files or directories to inspect (default: discovered project sources)
        #[arg(help = "Python files or directories; default: discover the project", long_help = None)]
        files: Vec<PathBuf>,
        #[command(flatten)]
        format: FormatFlags,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        /// Also check a barca server: the URL given, or with no URL the configured one
        /// (BARCA_SERVER, else [server] url). A configured server is checked without it
        #[arg(
            long,
            value_name = "URL",
            num_args = 0..=1,
            default_missing_value = "",
            conflicts_with = "local"
        )]
        #[arg(help = "Use a server (URL or configured); get/run execute its deployed code", long_help = None)]
        server: Option<String>,
        /// Check this machine only, without the configured server
        #[arg(long)]
        #[arg(help = "Use independent local state; ignore the configured server", long_help = None)]
        local: bool,
    },
    /// Read a run's recorded step output (stdout and stderr), without progress messages
    #[command(after_help = quick_help("logs", LOGS_HELP), after_long_help = LOGS_HELP, long_about = None)]
    Logs {
        /// Exact run id from get/run JSON or history (default: the most recent run; with
        /// --follow, the newest running run)
        run_id: Option<String>,
        /// Function name or exact node id (including a partition key when desired)
        #[arg(long)]
        step: Option<String>,
        /// Only the lines of this stream (default: both)
        #[arg(long, value_enum)]
        stream: Option<LogStreamArg>,
        /// Print a running run's lines as they arrive and exit when it ends (exit 0 when it
        /// succeeded, 130 when it was cancelled, 1 otherwise). With --json, one JSON object per
        /// line
        #[arg(short, long)]
        follow: bool,
        /// Text output: put each line's arrival time (UTC, milliseconds) before it. JSON always
        /// has it as `ts`
        #[arg(long)]
        timestamps: bool,
        #[command(flatten)]
        format: FormatFlags,
        /// Environment whose history to read
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Show recent run history, or one run's steps and errors
    #[command(after_help = quick_help("history", HISTORY_HELP), after_long_help = HISTORY_HELP, long_about = None)]
    History {
        /// One run in detail: its fields, the steps it recorded (the first 1000, failed steps
        /// always; --limit and --all change it), and each failed step's error, traceback and
        /// how its worker ended
        #[arg(value_name = "RUN_ID", conflicts_with_all = ["reconcile", "fields", "status", "target", "triggered_by", "not_triggered_by", "since", "until", "search", "activity"])]
        run_id: Option<String>,
        /// With a RUN_ID: every step and partition key of the run with the stored result it
        /// resolved to, computed or taken from the cache, one line each (with --json, one JSON
        /// object per line); reads this machine's history
        #[arg(long, requires = "run_id", conflicts_with_all = ["limit", "all"])]
        keys: bool,
        /// With --keys: only this node (a function name or node id)
        #[arg(long, value_name = "NAME", requires = "keys")]
        node: Option<String>,
        /// After verifying a run stopped, record it as interrupted; refuses a proven live owner.
        /// `all`: every run still recorded as running whose owner is not seen alive
        #[arg(long, value_name = "RUN_ID|all", conflicts_with_all = ["limit", "all", "status", "target", "triggered_by", "not_triggered_by", "since", "until", "search"])]
        reconcile: Option<String>,
        /// Only runs with one of these statuses (comma-separated): pending, running, success,
        /// skipped, failed, cancelled, interrupted; not_successful means failed, cancelled or interrupted
        #[arg(long, value_name = "STATUS[,...]")]
        status: Option<String>,
        /// Only runs whose target or job is this node (a function name or node id); runs of
        /// every node (`all`) are left out
        #[arg(long, value_name = "NAME")]
        target: Option<String>,
        /// Only runs started this way (comma-separated): manual, api, schedule, client, evaluation
        #[arg(long, value_name = "TRIGGER[,...]")]
        triggered_by: Option<String>,
        /// Without the runs started this way (comma-separated): schedule hides the cron
        /// ticks and keeps the runs that recorded no trigger
        #[arg(long, value_name = "T[,...]")]
        not_triggered_by: Option<String>,
        /// Only runs whose run id, target or job contains this text, whatever its case
        #[arg(long, value_name = "TEXT")]
        search: Option<String>,
        /// Instead of the runs: how many started in each of the last 24 hours (UTC), by status
        /// and by what started them, with each hour's median time and leading failure, counted
        /// over every recorded run; takes --status, --triggered-by, --not-triggered-by, --search
        #[arg(long, conflicts_with_all = ["reconcile", "fields", "target", "since", "until", "limit", "all"])]
        activity: bool,
        /// Only runs started at or after this: a duration back from now (30m, 24h, 7d, 2w), an
        /// RFC 3339 time or a UTC date (2026-10-22)
        #[arg(long, value_name = "WHEN")]
        since: Option<String>,
        /// Only runs started before this, written as --since is: with it, a window
        #[arg(long, value_name = "WHEN")]
        until: Option<String>,
        /// Maximum recent runs (default: every run in JSON, 10 in a human table); with a
        /// RUN_ID, the most steps listed (default 1000)
        #[arg(short, long)]
        limit: Option<usize>,
        /// Show every recorded run (no limit); with a RUN_ID, every step it recorded
        #[arg(long, conflicts_with = "limit")]
        all: bool,
        #[command(flatten)]
        format: FormatFlags,
        /// Output JSON with only these keys (comma-separated) on each entry of `runs`.
        /// Implies --json. An unknown key is a usage error listing the valid ones
        #[arg(long, value_delimiter = ',', value_parser = PossibleValuesParser::new(bounded::HISTORY_FIELDS))]
        #[arg(help = "Select JSON fields as a comma-separated list; implies --json", long_help = None)]
        fields: Option<Vec<String>>,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Evict cached results to keep .barca/ under its size limit, and pack small ones
    ///
    /// The same eviction barca runs after every get and run once .barca/ is over
    /// `[cache] max_size` (default 10% of the filesystem), on demand. Also packs the small
    /// results of partitioned assets into pack files, unless `[cache] pack_small = false`
    /// (`barca docs disk`).
    #[command(after_help = quick_help("gc", GC_HELP), after_long_help = GC_HELP, long_about = None)]
    Gc {
        /// A limit for this run in place of the configured one: 20GB, 500MB, 20GiB, bytes,
        /// 10% (of the filesystem) or off (only leftovers and superseded results)
        #[arg(long, value_name = "SIZE")]
        max_size: Option<String>,
        /// Print what would be evicted without deleting anything
        #[arg(long)]
        #[arg(help = "Preview cached and planned work; execute nothing and record no run", long_help = None)]
        dry_run: bool,
        #[command(flatten)]
        format: FormatFlags,
        /// Evict only this environment's results (leftovers are shared by all)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Show execution statistics for an asset
    #[command(after_help = quick_help("stats", STATS_HELP), after_long_help = STATS_HELP, long_about = None)]
    Stats {
        /// Target asset function name
        target: String,
        /// Python files or directories to read (default: every .py file under the project root that imports barca; see `barca docs discovery`)
        #[arg(help = "Python files or directories; default: discover the project", long_help = None)]
        files: Vec<PathBuf>,
        #[command(flatten)]
        format: FormatFlags,
        /// Output JSON with only these keys (comma-separated) on each entry of `recent_runs`.
        /// Implies --json. An unknown key is a usage error listing the valid ones
        #[arg(long, value_delimiter = ',', value_parser = PossibleValuesParser::new(bounded::STATS_FIELDS))]
        #[arg(help = "Select JSON fields as a comma-separated list; implies --json", long_help = None)]
        fields: Option<Vec<String>>,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Pin an asset to an earlier materialization, or list pins and versions
    ///
    /// A pinned asset is read by every run (downstream steps, `barca get`, schedules) as the
    /// materialization it is pinned at and is never computed until `barca unpin`. With no
    /// target, lists every pin.
    #[command(after_help = quick_help("pin", PIN_HELP), after_long_help = PIN_HELP, long_about = None)]
    Pin {
        /// The asset or complete key (e.g. orders[region=emea]); omit to list every pin
        target: Option<String>,
        /// Python files or directories to read (default: every .py file under the project root that imports barca; see `barca docs discovery`)
        #[arg(help = "Python files or directories; default: discover the project", long_help = None)]
        files: Vec<PathBuf>,
        /// Pin the successful materialization with this run hash (or a unique prefix of at
        /// least 6 characters), from `--versions`
        #[arg(long, value_name = "HASH", conflicts_with_all = ["previous", "versions", "from_file"])]
        run_hash: Option<String>,
        /// Pin the newest successful materialization before the latest one (roll back one version)
        #[arg(long, conflicts_with_all = ["versions", "from_file"])]
        previous: bool,
        /// Pin it to data you supply: a .json, .parquet, .csv or .pkl file, checked by loading
        /// it and recorded as an uploaded (override) materialization
        #[arg(long, value_name = "PATH", conflicts_with = "versions")]
        from_file: Option<PathBuf>,
        /// List the asset's recent successful materializations (one per run hash) instead of pinning
        #[arg(long)]
        versions: bool,
        /// With --versions, the most listed (default 20)
        #[arg(short, long, requires = "versions")]
        limit: Option<usize>,
        /// Why it is pinned, recorded with the pin and shown in the UI
        #[arg(long, value_name = "TEXT", conflicts_with = "versions")]
        reason: Option<String>,
        #[command(flatten)]
        format: FormatFlags,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Remove an asset's pin; the next run decides it as before
    #[command(after_help = quick_help("unpin", UNPIN_HELP), after_long_help = UNPIN_HELP, long_about = None)]
    Unpin {
        /// The pinned asset or complete key (e.g. orders[region=emea])
        target: String,
        /// Python files or directories to read (default: every .py file under the project root that imports barca; see `barca docs discovery`)
        #[arg(help = "Python files or directories; default: discover the project", long_help = None)]
        files: Vec<PathBuf>,
        #[command(flatten)]
        format: FormatFlags,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Manage runs, schedules and results on a server
    ///
    /// Binds to 127.0.0.1 by default (local only); --host changes the address.
    /// Authentication is opt-in with --auth token. POST /run and /get trigger async runs; poll
    /// GET /status/<run_id> for results.
    #[command(after_help = quick_help("serve", SERVE_HELP), after_long_help = SERVE_HELP, long_about = None)]
    Serve {
        /// Python files or directories to read (default: every .py file under the project root that imports barca; see `barca docs discovery`). A file added later is read only for the nodes a loaded file takes as inputs or names in a group, until a restart
        #[arg(help = "Python files or directories; default: discover the project", long_help = None)]
        files: Vec<PathBuf>,
        /// Require project bearer tokens; overrides BARCA_SERVER_AUTH and [server] auth
        #[arg(long)]
        auth: Option<barca_service::serve::AuthMode>,
        /// Port to bind on
        #[arg(short, long, default_value = "8274")]
        port: u16,
        /// IP address to bind on; 0.0.0.0 (or ::) listens on every interface. Use --auth token to require bearer credentials
        #[arg(long, default_value = "127.0.0.1")]
        #[arg(help = "Bind address; 0.0.0.0 exposes the unauthenticated API", long_help = None)]
        host: std::net::IpAddr,
        /// Dev mode: re-parse the DAG when a file it was read from changes. A file added later is read only for the nodes a loaded file takes as inputs or names in a group; its other nodes need a restart
        #[arg(long)]
        #[arg(help = "Reload changed source files; a new file is read only for nodes a loaded file names", long_help = None)]
        watch: bool,
        /// Disable the cron scheduler (Schedule(...) assets will not auto-fire)
        #[arg(long)]
        #[arg(help = "Disable scheduled runs", long_help = None)]
        no_schedule: bool,
        /// Timezone for cron evaluation: local (this machine's zone) or utc, in any letter case, or an IANA name such as America/New_York, which is case-sensitive. Any other value is a usage error
        #[arg(long, default_value = "local", value_parser = parse_timezone)]
        #[arg(help = "Cron timezone: local, utc or an IANA name such as America/New_York", long_help = None)]
        timezone: String,
        /// Inspect only: refuse runs, never schedule, read compatible WAL metadata in place
        #[arg(long)]
        read_only: bool,
        /// Seconds to wait for runs in flight after SIGTERM or SIGINT before stopping them and
        /// putting them back in the run queue for the next start (exit 0; a second signal
        /// cancels them instead, exit 1). Default: [server] drain_timeout in barca.toml, else
        /// 30. 0 requeues them at once
        #[arg(long, value_name = "SECONDS")]
        #[arg(help = "Shutdown grace period in seconds; unfinished runs requeue (default: config or 30)", long_help = None)]
        drain_timeout: Option<u64>,
        /// How many runs execute at once; the others wait in the run queue, in order. At least
        /// 1. Default: [server] max_runs in barca.toml, else one per core. Experimental
        #[arg(long, value_name = "N", value_parser = parse_max_runs)]
        #[arg(help = "Maximum concurrent runs; others queue (default: config or CPU count)", long_help = None)]
        max_runs: Option<usize>,
        /// The most the weight= of the steps running at once may add up to across every run
        /// of this server; a requested run's steps are admitted before a scheduled run's
        /// ([server] admission). At least 1. Default: [server] capacity in barca.toml, else
        /// none (each run has only its own). Experimental
        #[arg(long, value_name = "N", value_parser = parse_capacity)]
        #[arg(help = "Limit total running step weight across server runs (experimental)", long_help = None)]
        capacity: Option<usize>,
        /// Seconds a run may take before the server stops it (recorded as an error, steps that
        /// finished stay cached). 0: no limit. Default: [server] run_timeout_seconds in
        /// barca.toml, else no limit; Schedule(..., timeout_seconds=N) wins for its ticks
        #[arg(long, value_name = "SECONDS")]
        #[arg(help = "Run time limit in seconds; 0 disables it (default: config or unlimited)", long_help = None)]
        run_timeout: Option<u64>,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
    },
    /// Cancel a queued or running server run
    #[command(after_help = quick_help("cancel", CANCEL_HELP), after_long_help = CANCEL_HELP)]
    Cancel {
        /// Run id returned by the server
        run_id: String,
        #[command(flatten)]
        format: FormatFlags,
        /// Check the server's environment
        #[arg(long)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Show a barca server's run queue, or pause or resume it (experimental)
    ///
    /// The queue holds the runs a server accepted and has not finished, in order. It lives on
    /// the server: the command needs one (--server URL, BARCA_SERVER or [server] url).
    #[command(after_help = quick_help("queue", QUEUE_HELP), after_long_help = QUEUE_HELP, long_about = None)]
    Queue {
        /// pause: queued runs wait until resumed (runs in flight go on); resume: they start
        /// again. Omit to show the queue
        #[arg(value_enum)]
        action: Option<QueueAction>,
        #[command(flatten)]
        format: FormatFlags,
        /// The server's environment, checked against it (as for the other --server commands)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Pause assets on a barca server: scheduled runs skip them until resumed (experimental)
    ///
    /// TARGET is a node, named as for `barca get`, or a file (`pipeline.py`: every node of it).
    /// A scheduled tick does not compute a paused node: a paused target is a skipped step with
    /// reason `paused`, and a paused node upstream of a target is read as it is. `barca get` or
    /// `barca run` naming a paused node needs --allow-paused. Without TARGET, lists the paused
    /// nodes. Pauses live on the server (--server URL, BARCA_SERVER or [server] url).
    #[command(after_help = quick_help("pause", PAUSE_HELP), after_long_help = PAUSE_HELP, long_about = None)]
    Pause {
        /// The node or file to pause; omit to list the paused nodes
        #[arg(help = "Node, file.py, sink=PATH or '*' for the whole graph; omit to list pauses", long_help = None)]
        target: Option<String>,
        /// Pause every node downstream of TARGET too
        #[arg(long, requires = "target")]
        #[arg(help = "Also pause every node downstream of the target", long_help = None)]
        downstream: bool,
        /// Pause nothing: print what the pause would cover (`covers`: the nodes TARGET names,
        /// what --downstream adds, and the schedules whose ticks reach them)
        #[arg(long, requires = "target")]
        #[arg(help = "Pause nothing; print what the pause would cover", long_help = None)]
        dry_run: bool,
        /// Pause one schedule instead: the scheduled NODE's ticks do not fire until it is
        /// resumed (or --until passes). The ticks it skips are not caught up
        #[arg(long, value_name = "NODE", conflicts_with_all = ["target", "downstream", "dry_run"])]
        #[arg(help = "Pause the schedule of this scheduled node instead of nodes", long_help = None)]
        schedule: Option<String>,
        /// With --schedule: resume by itself at this time: a duration from now (30m, 2h, 7d)
        /// or an RFC 3339 time (2026-10-21T06:00:00Z), on the server's clock
        #[arg(long, value_name = "WHEN", requires = "schedule")]
        #[arg(help = "With --schedule: pause until a duration from now (2h) or an RFC 3339 time", long_help = None)]
        until: Option<String>,
        #[command(flatten)]
        format: FormatFlags,
        /// The server's environment, checked against it (as for the other --server commands)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Resume paused assets on a barca server (experimental)
    ///
    /// The next scheduled tick computes them again; the ticks they skipped are not caught up.
    #[command(after_help = quick_help("resume", RESUME_HELP), after_long_help = RESUME_HELP, long_about = None)]
    Resume {
        /// The node or file to resume
        #[arg(required_unless_present_any = ["all", "schedule"], conflicts_with = "all")]
        #[arg(help = "Node or file.py to resume", long_help = None)]
        target: Option<String>,
        /// Resume one paused schedule instead: the scheduled NODE fires again from its next tick
        #[arg(long, value_name = "NODE", conflicts_with_all = ["target", "downstream", "all"])]
        #[arg(help = "Resume the schedule of this scheduled node instead of nodes", long_help = None)]
        schedule: Option<String>,
        /// Also resume the nodes downstream of TARGET that a pause of TARGET holds; a node
        /// another pause holds stays paused
        #[arg(long, requires = "target")]
        #[arg(help = "Also resume the nodes below the target that its pause holds", long_help = None)]
        downstream: bool,
        /// Resume every paused node
        #[arg(long)]
        #[arg(help = "Resume every paused node", long_help = None)]
        all: bool,
        #[command(flatten)]
        format: FormatFlags,
        /// The server's environment, checked against it (as for the other --server commands)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// List all discovered definitions (assets, tasks, sensors) with their deps
    ///
    /// Scheduled definitions also show their next fire time, computed in this
    /// machine's local time (a server started with --timezone fires in that zone).
    #[command(after_help = quick_help("list", LIST_HELP), after_long_help = LIST_HELP, long_about = None)]
    List {
        /// Python files or directories to read (default: every .py file under the project root that imports barca; see `barca docs discovery`)
        #[arg(help = "Python files or directories; default: discover the project", long_help = None)]
        files: Vec<PathBuf>,
        #[command(flatten)]
        format: FormatFlags,
        /// Show the organizational hierarchy (groups are never executable nodes)
        #[arg(long, conflicts_with_all = ["limit", "all", "fields"])]
        groups: bool,
        /// Maximum nodes, in topological order (default: every node in JSON, 100 in a human table)
        #[arg(short, long)]
        limit: Option<usize>,
        /// Show every node (no limit)
        #[arg(long, conflicts_with = "limit")]
        all: bool,
        /// Output JSON with only these keys (comma-separated) on each entry of `nodes`.
        /// Implies --json. An unknown key is a usage error listing the valid ones
        #[arg(long, value_delimiter = ',', value_parser = PossibleValuesParser::new(bounded::LIST_FIELDS))]
        #[arg(help = "Select JSON fields as a comma-separated list; implies --json", long_help = None)]
        fields: Option<Vec<String>>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Show every node's cache state, last materialization and artifact shape (read-only)
    ///
    /// One aggregated view: what `barca list`, `--dry-run`, `barca history` and a look inside the
    /// artifact would each tell you. If the first positional arg ends in .py, all args are files;
    /// otherwise the first is a target (or several, comma-separated: `a,b`) and only the
    /// upstream cones of the targets are shown.
    #[command(after_help = quick_help("status", STATUS_HELP), after_long_help = STATUS_HELP, long_about = None)]
    Status {
        /// [TARGET[,TARGET...]] [file.py|dir/ ...] — both optional; no files reads the whole
        /// project (`barca docs discovery`)
        #[arg(help = "Target(s), then optional files/directories; omit files to discover the project", long_help = None)]
        args: Vec<String>,
        #[command(flatten)]
        format: FormatFlags,
        /// Maximum nodes, in topological order (default: every node in JSON, 100 in a human table)
        #[arg(short, long)]
        limit: Option<usize>,
        /// Show every node (no limit)
        #[arg(long, conflicts_with = "limit")]
        all: bool,
        /// Output JSON with only these keys (comma-separated) on each entry of `nodes`.
        /// Implies --json. An unknown key is a usage error listing the valid ones
        #[arg(long, value_delimiter = ',', value_parser = PossibleValuesParser::new(bounded::STATUS_FIELDS))]
        #[arg(help = "Select JSON fields as a comma-separated list; implies --json", long_help = None)]
        fields: Option<Vec<String>>,
        /// Include up to N sample rows from each json/parquet/CSV artifact (off by default; pickles
        /// are never sampled)
        #[arg(long, value_name = "N")]
        sample: Option<usize>,
        /// Show only nodes in these cache states (comma-separated): cached, unsynced, stale,
        /// never_run, partial, blocked, unknown, always_runs. The summary still counts every node.
        /// With --keys: only keys in these key states: failed, blocked, stale, never_run,
        /// pinned, fresh
        #[arg(long, value_name = "STATE", value_delimiter = ',')]
        state: Vec<String>,
        /// Keep nodes with this cause
        #[arg(long, conflicts_with_all = ["rollup", "keys", "overview", "grid", "key"], value_parser = PossibleValuesParser::new(barca_service::health::Cause::ALL.map(|v| v.as_str())))]
        cause: Option<String>,
        /// Keep nodes with this health
        #[arg(long, conflicts_with_all = ["rollup", "keys", "overview", "grid", "key"], value_parser = PossibleValuesParser::new(barca_service::health::Health::ALL.map(|v| v.as_str())))]
        health: Option<String>,
        /// Keep nodes with this root id
        #[arg(long, conflicts_with_all = ["rollup", "keys", "overview", "grid", "key"])]
        root: Option<String>,
        /// List problems by distance from fresh; omit work already in hand unless selected by cause
        #[arg(long)]
        problems: bool,
        /// Experimental: print the rollup instead of the nodes: counts by cause per group and
        /// file, in nodes and in assets, then what holds the nodes that are not fresh (the
        /// ranked roots) and the action that clears each
        #[arg(long, conflicts_with_all = ["limit", "all", "fields", "sample", "state", "problems"])]
        rollup: bool,
        /// Evaluate the rollup at the current second (server polls default to the minute)
        #[arg(long, requires = "rollup")]
        now: bool,
        /// Experimental: list the keys of the one partitioned TARGET instead of the nodes:
        /// each key's state, latest attempt, rows and error. --state, --needs-run, --value,
        /// --range, --error and --match filter (all must hold); --sort orders; --limit and
        /// --offset page (default: every key in JSON, 100 in a table)
        #[arg(long, conflicts_with_all = ["fields", "sample", "problems", "rollup", "grid", "key", "overview"])]
        #[arg(help = "Experimental: list the keys of one partitioned target, each with its state", long_help = None)]
        keys: bool,
        /// Experimental, with --keys: only the keys a run computes (failed, blocked, stale,
        /// never run)
        #[arg(long, requires = "keys")]
        #[arg(help = "Experimental, with --keys: only keys a run computes", long_help = None)]
        needs_run: bool,
        /// Experimental, with --keys: only keys whose DIMENSION is one of the values
        /// (region=apac,emea); repeat for another dimension
        #[arg(long, value_name = "DIM=VALUE[,VALUE]", requires = "keys")]
        #[arg(help = "Experimental, with --keys: only keys with these values of a dimension", long_help = None)]
        value: Vec<String>,
        /// Experimental, with --keys: only keys whose DIMENSION is between two of its values,
        /// in the dimension's order, both included (day=2026-01-01..2026-01-31)
        #[arg(long, value_name = "DIM=FROM..TO", requires = "keys")]
        #[arg(help = "Experimental, with --keys: only keys in a stretch of a dimension", long_help = None)]
        range: Option<String>,
        /// Experimental, with --keys: only the failed keys of one error group, by its number
        /// in the list of errors (0 is the most common)
        #[arg(long, value_name = "N", requires = "keys")]
        #[arg(help = "Experimental, with --keys: only the failed keys of error group N", long_help = None)]
        error: Option<usize>,
        /// Experimental, with --keys: only keys that contain TEXT, in any case
        #[arg(long = "match", value_name = "TEXT", requires = "keys")]
        #[arg(help = "Experimental, with --keys: only keys that contain TEXT", long_help = None)]
        text: Option<String>,
        /// Experimental, with --keys: the order: key (default), state (most urgent first),
        /// attempted (latest first), elapsed (slowest first), size (largest first), rows (most
        /// first)
        #[arg(long, value_name = "ORDER", requires = "keys", value_parser = PossibleValuesParser::new(["key", "state", "attempted", "elapsed", "size", "rows"]))]
        #[arg(help = "Experimental, with --keys: order by key, state, attempted, elapsed, size or rows", long_help = None)]
        sort: Option<String>,
        /// Experimental, with --keys: skip the first N matching keys (the next page after
        /// --limit N)
        #[arg(long, value_name = "N", requires = "keys")]
        #[arg(help = "Experimental, with --keys: skip the first N matching keys", long_help = None)]
        offset: Option<usize>,
        /// Experimental: print the keys of the one partitioned TARGET in one picture: the
        /// counts by state, what is wrong and where (each error of the failed keys, then
        /// blocked, stale and never-run keys, with the command that lists and the one that
        /// runs them), and the grid's rows; --limit bounds the rows
        #[arg(long, conflicts_with_all = ["fields", "sample", "state", "problems", "rollup", "grid", "key"])]
        #[arg(help = "Experimental: print one partitioned target's keys in one picture: counts, issues, rows", long_help = None)]
        overview: bool,
        /// Experimental: print every key's state of the one partitioned TARGET as a grid, one
        /// character per key; with --json, the whole grid in columns
        #[arg(long, conflicts_with_all = ["fields", "sample", "state", "problems", "rollup", "key"])]
        #[arg(help = "Experimental: print one partitioned target's keys as a grid of states", long_help = None)]
        grid: bool,
        /// Experimental: show one key of the one partitioned TARGET: its state in each node of
        /// its chain, its attempts, what it wrote and what it read (--sample N adds rows)
        #[arg(long, value_name = "KEY", conflicts_with_all = ["fields", "state", "problems", "rollup", "limit", "all"])]
        #[arg(help = "Experimental: show one key (day=2026-01-01,region=apac) of one partitioned target", long_help = None)]
        key: Option<String>,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Query cached results with SQL (DuckDB) — each asset is a named view
    ///
    /// No pipeline step executes or new run is recorded. Partition expressions may evaluate
    /// Python; explicit SQL COPY can write files.
    #[command(after_help = quick_help("sql", SQL_HELP), after_long_help = SQL_HELP, long_about = None)]
    Sql {
        /// The SQL query (DuckDB dialect); quote it as one argument
        #[arg(required_unless_present = "file")]
        query: Option<String>,
        /// Python files or directories to read (default: every .py file under the project root
        /// that imports barca; see `barca docs discovery`)
        #[arg(help = "Python files or directories; default: discover the project", long_help = None)]
        files: Vec<PathBuf>,
        /// Run the statements of a SQL file in order, in one DuckDB (`-` reads stdin). No
        /// query is typed then: every positional is a Python file or directory. The first
        /// statement that fails ends the command (exit 2)
        #[arg(short = 'f', long, value_name = "SQL_FILE")]
        #[arg(help = "Run the statements of a SQL file in order (- for stdin); the first failure stops it", long_help = None)]
        file: Option<PathBuf>,
        #[command(flatten)]
        format: FormatFlags,
        /// Maximum number of rows to return
        #[arg(short, long, default_value_t = bounded::LIST_DEFAULT_LIMIT)]
        limit: usize,
        /// Return every row (no limit)
        #[arg(long, conflicts_with = "limit")]
        all: bool,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
        #[command(flatten)]
        server: ServerFlags,
    },
    /// Metadata backups: list them, put one back in place of the local database, or start over
    ///
    /// With a remote store, the metadata DB is backed up on the minute checkpoint and at the
    /// end of each run, five copies kept locally and in the store. Nothing is restored unless
    /// you ask.
    #[command(after_help = quick_help("state", STATE_HELP), after_long_help = STATE_HELP, long_about = None, subcommand_required = true)]
    State {
        #[command(subcommand)]
        command: StateCommand,
    },
    /// Show the built-in manual: concepts, output formats, examples, agent conventions
    ///
    /// Topics are compiled into the binary, so this works offline and always matches the
    /// installed version. With no topic it prints an index.
    #[command(after_help = quick_help("docs", DOCS_HELP), after_long_help = DOCS_HELP, long_about = None)]
    Docs {
        /// Topic to show (omit for the index), e.g. types, cache, examples/duckdb
        topic: Option<String>,
        /// Print every topic in one stream
        #[arg(long, conflicts_with = "topic")]
        all: bool,
        /// Emit JSON instead of markdown
        #[arg(long)]
        json: bool,
        /// Print markdown, the default even when piped (accepted like every read command's
        /// --pretty)
        #[arg(long, conflicts_with_all = ["json", "fields"])]
        pretty: bool,
        /// Output JSON with only these keys (comma-separated) on each entry of `topics`, or on
        /// the one topic. Implies --json. An unknown key is a usage error listing the valid ones
        #[arg(long, value_delimiter = ',', value_parser = PossibleValuesParser::new(bounded::DOCS_FIELDS))]
        #[arg(help = "Select JSON fields as a comma-separated list; implies --json", long_help = None)]
        fields: Option<Vec<String>>,
    },
    /// Print version information
    Version,
}

/// `barca queue pause|resume`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum QueueAction {
    /// Hold every queued run back until resumed
    Pause,
    /// Let queued runs start again, in order
    Resume,
}

// `barca state ...`.
#[derive(clap::Subcommand)]
pub(crate) enum StateCommand {
    /// List the metadata backups, local and in the store, newest first
    #[command(after_help = quick_help("state backups", STATE_BACKUPS_HELP), after_long_help = STATE_BACKUPS_HELP, long_about = None)]
    Backups {
        #[command(flatten)]
        format: FormatFlags,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
    },
    /// Put a metadata backup in place of the local database (the current one is kept aside)
    #[command(after_help = quick_help("state restore", STATE_RESTORE_HELP), after_long_help = STATE_RESTORE_HELP, long_about = None)]
    Restore {
        /// Which backup: its index in `barca state backups` (1 = newest) or its name; default
        /// the newest. Or the path of a database file, such as one `barca state reset` moved
        /// aside
        #[arg(long, value_name = "N|NAME|PATH")]
        #[arg(help = "Backup index (1 = newest), name or database path; default: newest backup", long_help = None)]
        from: Option<String>,
        #[command(flatten)]
        format: FormatFlags,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
    },
    /// Start the metadata database over: move it aside and create an empty one (experimental)
    #[command(after_help = quick_help("state reset", STATE_RESET_HELP), after_long_help = STATE_RESET_HELP, long_about = None)]
    Reset {
        /// Do not ask: required when stdin is not a terminal
        #[arg(long, short = 'y')]
        yes: bool,
        #[command(flatten)]
        format: FormatFlags,
        /// Environment name (separates cache/state per environment)
        #[arg(long)]
        #[arg(help = "Use a separate cache and history for this environment", long_help = None)]
        env: Option<String>,
    },
}

fn parse_max_runs(value: &str) -> Result<usize, String> {
    match value.parse::<usize>() {
        Ok(n) if n >= 1 => Ok(n),
        _ => Err(format!(
            "'{value}' is not a number of runs: give 1 or more (how many runs execute at once)"
        )),
    }
}

fn parse_capacity(value: &str) -> Result<usize, String> {
    match value.parse::<usize>() {
        Ok(n) if n >= 1 => Ok(n),
        _ => Err(format!(
            "'{value}' is not a capacity: give 1 or more (the most the weight= of the steps \
             running at once may add up to)"
        )),
    }
}

fn parse_timezone(value: &str) -> Result<String, String> {
    barca_service::schedule::Zone::parse(value).map(|_| value.to_string())
}

#[cfg(test)]
impl Cli {
    /// Expand every deferred subcommand for contract and schema inspection.
    pub(crate) fn schema() -> clap::Command {
        use clap::CommandFactory;
        let mut command = Self::command().disable_help_subcommand(true);
        command.build();
        command
    }
}
