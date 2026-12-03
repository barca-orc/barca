//! Configuration resolution — barca.toml, environment variables, CLI flags.
//!
//! The project root is the nearest directory at or above the cwd holding barca.toml
//! (`find_root`); without one, the cwd is the root. The CLI changes into the root before
//! anything else runs, so `.barca/`, relative paths in user code, and node ids are anchored
//! there wherever barca is invoked from. barca.toml is then read from the (new) cwd.
//!
//! Precedence for every value: CLI flag > environment variable > barca.toml
//! > built-in default.

use crate::BarcaError;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};

pub const CONFIG_FILE: &str = "barca.toml";
pub const DEFAULT_ENV: &str = "default";

// ─── Server auth ─────────────────────────────────────────────────────────────

// `[server] auth`, `BARCA_SERVER_AUTH` and `barca serve --auth`: whether the server requires
// project API tokens (#187).

/// Whether the server requires project API tokens.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthMode {
    #[default]
    Off,
    Token,
}
impl std::str::FromStr for AuthMode {
    type Err = String;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "off" => Ok(Self::Off),
            "token" => Ok(Self::Token),
            _ => Err("server auth must be off or token".into()),
        }
    }
}

// ─── Raw file shape ──────────────────────────────────────────────────────────

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct BarcaToml {
    pub default_env: Option<String>,
    /// Every command that reads or writes an environment must name it with `--env` or
    /// `BARCA_ENV` (#627); `BARCA_REQUIRE_ENV` overrides it.
    pub require_env: Option<bool>,
    pub remote: Option<RemoteToml>,
    pub discovery: Option<DiscoveryToml>,
    pub cache: Option<CacheToml>,
    pub server: Option<ServerToml>,
    pub execution: Option<ExecutionToml>,
    pub telemetry: Option<TelemetryToml>,
}

/// `[telemetry]`: what the telemetry integrations need beyond their environment variables.
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(deny_unknown_fields)]
pub struct TelemetryToml {
    /// The Datadog site traces go to (`datadoghq.com`, `datadoghq.eu`, `us3.datadoghq.com`):
    /// where the web UI's "View trace" links open. `DD_SITE` wins over it.
    pub datadog_site: Option<String>,
}

/// The Datadog web app a step's trace link opens (`https://app.datadoghq.com`): from `DD_SITE`,
/// else `[telemetry] datadog_site`, else Datadog's default site `datadoghq.com` when
/// `datadog_on` (`telemetry::is_on("datadog")`: `BARCA_TELEMETRY` switches the Datadog
/// integration on). `None` when none applies; a usage error for a site that is not a host name.
pub fn datadog_app_url(cwd: &Path, datadog_on: bool) -> Result<Option<String>, BarcaError> {
    let file = load_toml(cwd)?.unwrap_or_default();
    datadog_app_url_with(Vars::Process, file.telemetry.as_ref(), datadog_on)
}

fn datadog_app_url_with(
    vars: Vars<'_>,
    file: Option<&TelemetryToml>,
    datadog_on: bool,
) -> Result<Option<String>, BarcaError> {
    let (site, source) = match (
        vars.get("DD_SITE"),
        file.and_then(|t| t.datadog_site.clone()),
    ) {
        (Some(site), _) => (site, "DD_SITE"),
        (None, Some(site)) => (site, "[telemetry] datadog_site"),
        (None, None) if datadog_on => ("datadoghq.com".to_string(), "default"),
        (None, None) => return Ok(None),
    };
    datadog_site_app_url(&site)
        .map(Some)
        .ok_or_else(|| {
            BarcaError::Usage(format!(
                "{source}: expected a Datadog site such as datadoghq.com or us3.datadoghq.com, got '{site}'"
            ))
        })
}

/// `[execution]`: how much runs at once (#436).
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(deny_unknown_fields)]
pub struct ExecutionToml {
    /// The most the `weight=` of the steps running at once may add up to. The pool size when
    /// not set.
    pub capacity: Option<toml::Value>,
    /// How many worker processes a run may start (`BARCA_POOL_SIZE` wins over it). When not
    /// set: the cores, or the capacity when that is smaller (#628).
    pub pool_size: Option<toml::Value>,
    /// How many bytes of prepared sinks may wait on local disk to be published (#1006):
    /// `"20GB"`, `"500MB"`, `"20GiB"`, a number of bytes, `"10%"` of the filesystem, or
    /// `"off"`. 8 GiB when not set.
    pub sink_staging_max_size: Option<toml::Value>,
    /// The memory the estimates of a run's steps running at once may add up to (#1152):
    /// `"12GB"`, `"500MB"`, `"12GiB"`, a number of bytes, or `"off"`. Off when not set.
    pub memory_budget: Option<toml::Value>,
}

/// A memory budget that was set, in bytes, and where (#1152).
pub type MemoryBudget = Option<(u64, &'static str)>;

/// A memory budget from `env` (when set) or `toml` (the key `key` of the file): a size in the
/// grammar of `[cache] max_size` without a percentage, or `"off"`. `None` when neither sets
/// one, or it is `"off"`.
fn memory_budget_with(
    vars: Vars<'_>,
    env: &'static str,
    toml: Option<&toml::Value>,
    key: &'static str,
) -> Result<MemoryBudget, BarcaError> {
    let parse = |raw: &str, source: &'static str| match crate::cache_size::parse(raw) {
        Ok(crate::cache_size::MaxSize::Off) => Ok(None),
        Ok(crate::cache_size::MaxSize::Bytes(n)) => Ok(Some((n, source))),
        Ok(crate::cache_size::MaxSize::Percent(_)) => Err(BarcaError::Usage(format!(
            "{source}: a memory budget is a size such as \"12GB\" or \"off\", not a percentage"
        ))),
        Err(e) => Err(BarcaError::Usage(format!(
            "{source}: {}",
            e.replace("cache size", "memory budget")
        ))),
    };
    if let Some(raw) = vars.get(env) {
        return parse(&raw, env);
    }
    match toml {
        None => Ok(None),
        Some(toml::Value::String(raw)) => parse(raw, key),
        Some(toml::Value::Integer(n)) => parse(&n.to_string(), key),
        Some(other) => Err(BarcaError::Usage(format!(
            "{key}: expected a string such as \"12GB\" or \"off\", or a number of bytes, got \
             {other}"
        ))),
    }
}

/// `BARCA_MEMORY_BUDGET` > `[execution] memory_budget` (#1152).
fn execution_memory_budget(
    vars: Vars<'_>,
    file: Option<&ExecutionToml>,
) -> Result<MemoryBudget, BarcaError> {
    memory_budget_with(
        vars,
        "BARCA_MEMORY_BUDGET",
        file.and_then(|e| e.memory_budget.as_ref()),
        "[execution] memory_budget",
    )
}

/// `BARCA_SERVER_MEMORY_BUDGET` > `[server] memory_budget` (#1152).
fn server_memory_budget(
    vars: Vars<'_>,
    file: Option<&ServerToml>,
) -> Result<MemoryBudget, BarcaError> {
    memory_budget_with(
        vars,
        "BARCA_SERVER_MEMORY_BUDGET",
        file.and_then(|s| s.memory_budget.as_ref()),
        "[server] memory_budget",
    )
}

/// The memory budget of the project at `cwd` (its barca.toml and the environment), for
/// commands that resolve nothing else (`barca plan`).
pub fn memory_budget_in(cwd: &Path) -> Result<MemoryBudget, BarcaError> {
    let file = load_toml(cwd)?.unwrap_or_default();
    execution_memory_budget(Vars::Process, file.execution.as_ref())
}

/// A pool size that was set (`BARCA_POOL_SIZE` > `[execution] pool_size`), and where.
pub type PoolSetting = Option<(usize, &'static str)>;

fn pool_setting_with(
    vars: Vars<'_>,
    file: Option<&ExecutionToml>,
) -> Result<PoolSetting, BarcaError> {
    if let Some(n) = vars
        .get("BARCA_POOL_SIZE")
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
    {
        return Ok(Some((n, "BARCA_POOL_SIZE")));
    }
    match file.and_then(|e| e.pool_size.as_ref()) {
        None => Ok(None),
        Some(toml::Value::Integer(n)) if *n >= 1 => {
            Ok(Some((*n as usize, "[execution] pool_size")))
        }
        Some(other) => Err(BarcaError::Usage(format!(
            "[execution] pool_size: expected a whole number of at least 1, got {other}"
        ))),
    }
}

/// A capacity that was set (`BARCA_CAPACITY` > `[execution] capacity`), and where.
pub type CapacitySetting = Option<(usize, &'static str)>;

fn capacity_setting_with(
    vars: Vars<'_>,
    file: Option<&ExecutionToml>,
) -> Result<CapacitySetting, BarcaError> {
    let invalid = |source: &str, got: &str| {
        BarcaError::Usage(format!(
            "{source}: expected a whole number of at least 1, got {got}"
        ))
    };
    if let Some(raw) = vars.get("BARCA_CAPACITY") {
        return match raw.trim().parse::<usize>() {
            Ok(n) if n >= 1 => Ok(Some((n, "BARCA_CAPACITY"))),
            _ => Err(invalid("BARCA_CAPACITY", &format!("'{raw}'"))),
        };
    }
    match file.and_then(|e| e.capacity.as_ref()) {
        None => Ok(None),
        Some(toml::Value::Integer(n)) if *n >= 1 => Ok(Some((*n as usize, "[execution] capacity"))),
        Some(other) => Err(invalid("[execution] capacity", &other.to_string())),
    }
}

/// The capacity and pool size settings of the project at `cwd` (its barca.toml and the
/// environment), for commands that resolve nothing else (`barca plan`).
pub fn execution_in(cwd: &Path) -> Result<(CapacitySetting, PoolSetting), BarcaError> {
    execution_with(cwd, Vars::Process)
}

fn execution_with(
    cwd: &Path,
    vars: Vars<'_>,
) -> Result<(CapacitySetting, PoolSetting), BarcaError> {
    let file = load_toml(cwd)?.unwrap_or_default();
    Ok((
        capacity_setting_with(vars, file.execution.as_ref())?,
        pool_setting_with(vars, file.execution.as_ref())?,
    ))
}

/// The Datadog web app for `site` (`DD_SITE`, `[telemetry] datadog_site`): `app.` before a
/// two-label site (`datadoghq.com`, `datadoghq.eu`, `ddog-gov.com`), a regional site
/// (`us3.datadoghq.com`, `ap1.datadoghq.com`) as it is. `None` for a value that is not a host
/// name.
pub fn datadog_site_app_url(site: &str) -> Option<String> {
    let site = site.trim().trim_end_matches('/').to_ascii_lowercase();
    let host_like = !site.is_empty()
        && site.contains('.')
        && site.split('.').all(|label| {
            !label.is_empty() && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        });
    if !host_like {
        return None;
    }
    if site.starts_with("app.") || site.split('.').count() > 2 {
        Some(format!("https://{site}"))
    } else {
        Some(format!("https://app.{site}"))
    }
}

/// `[cache]`: how much disk `.barca/` may use (RFC-0012, see `gc`).
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(deny_unknown_fields)]
pub struct CacheToml {
    /// `"20GB"`, `"500MB"`, `"20GiB"`, a number of bytes, `"10%"` of the filesystem, or `"off"`.
    pub max_size: Option<toml::Value>,
    /// The metadata database's share of `max_size`, in the same grammar. Not set: 10% of
    /// `max_size`, at most 1 GiB (#1082).
    pub metadata_max_size: Option<toml::Value>,
}

/// `[server]`: the `barca serve` this project's commands talk to (RFC-0007), and how
/// `barca serve` behaves.
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(deny_unknown_fields)]
pub struct ServerToml {
    /// Opt-in bearer authentication for this project.
    pub auth: Option<AuthMode>,
    /// Additional DNS host names accepted by a loopback HTTP listener, for trusted proxies.
    pub allowed_hosts: Option<Vec<String>>,
    /// The server's base URL, `http://` or `https://`, with any proxy prefix.
    pub url: Option<String>,
    /// Seconds a stopping server waits for in-flight runs before it cancels them
    /// (`--drain-timeout` overrides it). 0 cancels them at once.
    pub drain_timeout: Option<u64>,
    /// How many runs `barca serve` executes at once (`--max-runs` overrides it); the others
    /// wait in its run queue. At least 1; default one per core.
    pub max_runs: Option<usize>,
    /// The most the `weight=` of the steps running at once may add up to across every run of
    /// `barca serve` (`--capacity` overrides it). Not set: each run has only its own (#628).
    pub capacity: Option<toml::Value>,
    /// Seconds a run under `barca serve` may take before it is stopped (`--run-timeout`
    /// overrides it). 0 or not set: no limit (#628).
    pub run_timeout_seconds: Option<toml::Value>,
    /// The order of the shared capacity's line: `"requested_first"` (the default: a requested
    /// run's steps go ahead of a scheduled run's) or `"first_come"` (#1003).
    pub admission: Option<toml::Value>,
    /// Under `admission = "requested_first"`, the seconds a scheduled run's step waits at most
    /// before it goes ahead of requested ones. At least 1; default
    /// [`DEFAULT_SCHEDULED_MAX_WAIT_SECS`].
    pub scheduled_max_wait_seconds: Option<toml::Value>,
    /// Under `admission = "requested_first"`, the share of the capacity's time scheduled runs
    /// get at least while requested and scheduled steps both wait for it (#1105): a number
    /// from 0 (no share) to 1. Default [`DEFAULT_SCHEDULED_SHARE_PERMILLE`] / 1000.
    pub scheduled_share: Option<toml::Value>,
    /// Seconds the CLI waits for one answer from a server before it gives up (#1082):
    /// `BARCA_SERVER_REQUEST_TIMEOUT` overrides it. At least 1; default
    /// [`DEFAULT_REQUEST_TIMEOUT_SECS`].
    pub request_timeout_seconds: Option<toml::Value>,
    /// Seconds the CLI waits for this project's `barca serve` to answer `GET /health` before
    /// it runs a command on this machine instead (#1082): `BARCA_SERVER_HEALTH_TIMEOUT`
    /// overrides it. At least 1; default [`DEFAULT_HEALTH_TIMEOUT_SECS`].
    pub health_timeout_seconds: Option<toml::Value>,
    /// The memory the estimates of the steps running at once may add up to across every run of
    /// `barca serve` (#1152), in the grammar of `[execution] memory_budget`. Needs a shared
    /// capacity (`[server] capacity` or `--capacity`). Off when not set.
    pub memory_budget: Option<toml::Value>,
}

/// The default of `[server] scheduled_share`, in thousandths: a quarter.
pub const DEFAULT_SCHEDULED_SHARE_PERMILLE: u16 = 250;

/// How the capacity a server's runs share orders the steps that wait for it
/// (`[server] admission`, `[server] scheduled_max_wait_seconds`, #1003).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerAdmission {
    /// A requested run's step goes ahead of a scheduled run's, unless that one has waited
    /// `max_wait_secs`.
    RequestedFirst { max_wait_secs: u64 },
    /// First come, first served, whatever started the run.
    FirstCome,
}

impl Default for ServerAdmission {
    fn default() -> Self {
        ServerAdmission::RequestedFirst {
            max_wait_secs: DEFAULT_SCHEDULED_MAX_WAIT_SECS,
        }
    }
}

/// How long a scheduled run's step waits at most behind requested ones by default.
pub const DEFAULT_SCHEDULED_MAX_WAIT_SECS: u64 = 120;

/// How long `barca serve` waits for in-flight runs on SIGTERM or SIGINT by default: the
/// grace period Kubernetes gives a pod.
pub(crate) const DEFAULT_DRAIN_TIMEOUT_SECS: u64 = 30;

/// `[discovery]`: which files a walk of the project finds (see `discover`).
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryToml {
    /// Root-relative globs; when set, only matching files are discovered.
    pub include: Option<Vec<String>>,
    /// Root-relative globs removed from what the walk finds.
    pub exclude: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RemoteToml {
    pub uri: Option<String>,
    pub artifacts_uri: Option<String>,
    /// Routine metadata backup cadence; final process backups remain enabled.
    pub backup_interval: Option<String>,
    /// Removed in 0.26.0 with the shared history (RFC-0009); read only to refuse it by name.
    pub state_uri: Option<toml::Value>,
    /// Removed in 0.26.0 with `optimistic` mode (RFC-0009); read only to refuse it by name.
    pub state: Option<toml::Value>,
    /// Removed in 0.26.0 with the conditional push (RFC-0009); read only to refuse it by name.
    pub push_retries: Option<toml::Value>,
    /// Concurrent artifact uploads/downloads by the transfer helper.
    pub transfer_concurrency: Option<usize>,
    /// Seconds one transfer attempt may run before it is failed as stalled.
    pub transfer_timeout: Option<u64>,
    /// Per-fsspec-protocol option tables, e.g. `[remote.storage_options.abfs]`.
    pub storage_options: Option<toml::Table>,
}

// ─── Resolved configuration ──────────────────────────────────────────────────

/// The release that removed the shared history: `optimistic` mode, `[remote] state`,
/// `BARCA_STATE` and the settings that went with them (RFC-0009).
pub(crate) const SHARED_HISTORY_REMOVED_IN: &str = "0.26.0";

/// How many metadata backups are kept, in the store and in the local backup directory each.
pub const BACKUPS_KEPT: usize = 5;

/// Routine metadata backup policy. `None` disables routine work, never final backups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackupInterval(pub Option<std::time::Duration>);

impl BackupInterval {
    pub fn parse(raw: &str) -> Result<Self, BarcaError> {
        let raw = raw.trim();
        if raw == "off" {
            return Ok(Self(None));
        }
        let (digits, unit) = match raw.as_bytes().last() {
            Some(b's') => (&raw[..raw.len() - 1], 1u64),
            Some(b'm') => (&raw[..raw.len() - 1], 60),
            Some(b'h') => (&raw[..raw.len() - 1], 3600),
            Some(b'd') => (&raw[..raw.len() - 1], 86400),
            _ => (raw, 1),
        };
        let seconds = (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
            .then(|| digits.parse::<u64>().ok().and_then(|n| n.checked_mul(unit)))
            .flatten()
            .filter(|n| *n > 0);
        if let Some(seconds) = seconds {
            let duration = std::time::Duration::from_secs(seconds);
            if std::time::Instant::now().checked_add(duration).is_some() {
                return Ok(Self(Some(duration)));
            }
        }
        Err(BarcaError::Usage(
            "backup_interval: expected off or a positive integer duration (s, m, h, d)".into(),
        ))
    }
}

#[cfg(test)]
mod backup_interval_tests {
    use super::*;

    #[test]
    fn duration_grammar_is_strict_and_checked() {
        for (raw, seconds) in [
            ("1", 1),
            (" 2s ", 2),
            ("3m", 180),
            ("2h", 7200),
            ("1d", 86400),
        ] {
            assert_eq!(
                BackupInterval::parse(raw).unwrap().0,
                Some(std::time::Duration::from_secs(seconds))
            );
        }
        assert_eq!(
            BackupInterval::parse(" off ").unwrap(),
            BackupInterval(None)
        );
        for raw in [
            "",
            " ",
            "0",
            "0m",
            "-1",
            "+1",
            "1.5m",
            "1h2m",
            "1ms",
            "OFF",
            "18446744073709551615d",
        ] {
            assert!(
                matches!(BackupInterval::parse(raw), Err(BarcaError::Usage(_))),
                "{raw:?}"
            );
        }
    }
}

/// Where the environment name came from (`--env` > `BARCA_ENV` > `default_env` > built-in).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvSource {
    Flag,
    EnvVar,
    DefaultEnv,
    BuiltIn,
}

impl EnvSource {
    fn describe(self) -> &'static str {
        match self {
            EnvSource::Flag => "--env",
            EnvSource::EnvVar => "BARCA_ENV",
            EnvSource::DefaultEnv => "default_env in barca.toml",
            EnvSource::BuiltIn => "built-in default",
        }
    }
}

/// A server's ledger client, attached to a command's config. The client type lives above the
/// config (in `ledger`, which attaches and reads it back), so the config holds it opaquely,
/// with the URL it shows in `Debug` (credentials left out).
#[derive(Clone)]
pub struct AttachedLedger {
    shown_url: String,
    client: std::sync::Arc<dyn std::any::Any + Send + Sync>,
}

impl AttachedLedger {
    /// Hold `client`, whose server is at `url`.
    pub fn new<T: std::any::Any + Send + Sync>(url: &str, client: T) -> Self {
        Self {
            shown_url: crate::uri::diagnostic_url(url),
            client: std::sync::Arc::new(client),
        }
    }

    /// The client, when it is a `T`.
    pub fn get<T: std::any::Any>(&self) -> Option<&T> {
        self.client.downcast_ref()
    }
}

impl std::fmt::Debug for AttachedLedger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ledger")
            .field("url", &self.shown_url)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedConfig {
    /// Project root used for project-wide state, independent of environment.
    pub project_root: PathBuf,
    /// Explicit process-wide remote-off override; historical remote results stay
    /// recorded but cannot be read by this process.
    pub remote_off: bool,
    /// Validated environment name (path/URI segment).
    pub env: String,
    /// Which setting chose [`Self::env`].
    pub env_source: EnvSource,
    /// Local metadata DB path for this env. Only `barca state restore` ever replaces it.
    pub db_path: String,
    /// Artifact store root: the local artifact dir, or a remote URI / shared
    /// directory. Recorded in the metadata DB; see [`Self::remote_artifacts`].
    pub artifact_root: String,
    /// Where workers write and read artifacts for this env. Always local —
    /// with a separate store it doubles as the local cache of that store.
    pub local_artifact_dir: String,
    /// Concurrent transfers to/from a separate artifact store.
    pub transfer_concurrency: usize,
    /// Per-attempt transfer limit, from when the attempt starts.
    pub transfer_timeout_secs: u64,
    /// Where this environment's metadata backups go in the store (`{uri}/{env}/state/backups`),
    /// when a remote store is configured with `[remote] uri` / `BARCA_REMOTE_URI` (RFC-0009).
    /// Backups are taken only when this is set.
    pub backup_uri: Option<String>,
    pub backup_interval: BackupInterval,
    /// Merged storage options (toml ⊕ env, env keys win), serialized as the
    /// JSON that `BARCA_STORAGE_OPTIONS` carries to child processes.
    pub storage_options_json: Option<String>,
    /// How much disk `.barca/` may use: `BARCA_CACHE_MAX_SIZE` > `[cache] max_size` > 10% of
    /// the filesystem.
    pub cache_max_size: crate::cache_size::MaxSize,
    /// Where [`Self::cache_max_size`] came from, for messages.
    pub cache_max_size_source: &'static str,
    /// The metadata database's share of the limit: `BARCA_CACHE_METADATA_MAX_SIZE` >
    /// `[cache] metadata_max_size`; `None`: 10% of the limit, at most 1 GiB (#1082).
    pub cache_metadata_max_size: Option<crate::cache_size::MaxSize>,
    /// How many bytes of prepared sinks may wait to be published before a step publishes its
    /// own: `BARCA_SINK_STAGING_MAX_SIZE` > `[execution] sink_staging_max_size` > 8 GiB.
    pub sink_staging_max_size: crate::cache_size::MaxSize,
    /// `[server] drain_timeout`: seconds `barca serve` waits for in-flight runs once told to
    /// stop, before it cancels them. Only `serve` reads it.
    pub drain_timeout_secs: u64,
    /// `[server] max_runs`: how many runs `barca serve` executes at once (`None`: one per
    /// core). Only `serve` reads it.
    pub server_max_runs: Option<usize>,
    /// Authentication mode; defaults to off.
    pub server_auth: AuthMode,
    /// Additional DNS host names allowed by a loopback listener.
    pub server_allowed_hosts: Vec<String>,
    /// `[server] capacity`: the weight budget every run of `barca serve` shares (`None`: each
    /// run has only its own). Only `serve` reads it.
    pub server_capacity: Option<(usize, &'static str)>,
    /// `[server] admission` and `[server] scheduled_max_wait_seconds`: the order of that
    /// capacity's line. Only `serve` reads it.
    pub server_admission: ServerAdmission,
    /// `[server] scheduled_share` in thousandths (0 under `first_come`): of the shared
    /// capacity's time, what scheduled runs get at least while both kinds wait (#1105).
    pub server_scheduled_share_permille: u16,
    /// `BARCA_SERVER_MEMORY_BUDGET` > `[server] memory_budget`: the memory budget every run of
    /// `barca serve` shares (#1152). Only `serve` reads it.
    pub server_memory_budget: MemoryBudget,
    /// `[server] run_timeout_seconds`: how long a run under `barca serve` may take (`None`:
    /// not set; `Some(0)`: no limit). Only `serve` reads it.
    pub server_run_timeout_secs: Option<(u64, &'static str)>,
    /// The configured server (`BARCA_SERVER`, else `[server] url`): its ledger is what `get` and
    /// `run` use unless `--local` (RFC-0007 section 4.1). `None` when none is configured.
    pub server_url: Option<String>,
    /// `BARCA_CAPACITY` > `[execution] capacity`, when set: the most the `weight=` of the steps
    /// running at once may add up to. `None` leaves it at the pool size (#436).
    pub capacity: CapacitySetting,
    /// `BARCA_POOL_SIZE` > `[execution] pool_size`, when set: how many worker processes a run
    /// may start. `None`: the cores, or the capacity when it is smaller (#628).
    pub pool_size: PoolSetting,
    /// `BARCA_MEMORY_BUDGET` > `[execution] memory_budget`, when set: the most the memory
    /// estimates of a run's steps running at once may add up to (#1152).
    pub memory_budget: MemoryBudget,
    /// The ledger this command runs against: attached by the CLI's `get` and `run` from the
    /// configured server unless `--local`, never by `barca serve`, which is the ledger. The
    /// client lives above the config, which holds it opaquely ([`AttachedLedger`]).
    pub ledger: Option<AttachedLedger>,
    /// Check the artifact store at the start of a run even when it was checked in the last 5
    /// minutes (#593): set by `get -o url`, which signs objects the store must hold.
    pub check_store: bool,
}

impl ResolvedConfig {
    /// Disposable evidence must outlive a server reader's temporary metadata view.
    pub fn inspection_cache_path(&self) -> PathBuf {
        self.project_root
            .join(".barca/inspection-cache")
            .join(format!("{}.json", self.env))
    }

    /// This environment's local backup directory: `backups/` beside the metadata DB
    /// (`.barca/backups`, or `.barca/envs/<env>/backups` for a named environment).
    pub fn local_backup_dir(&self) -> PathBuf {
        Path::new(&self.db_path)
            .parent()
            .map_or_else(|| PathBuf::from("backups"), |dir| dir.join("backups"))
    }

    pub fn allows_artifact(&self, path: &str) -> bool {
        !self.remote_off || local_artifact(path, &self.local_artifact_dir)
    }

    /// True when the artifact store is separate from the local artifact dir,
    /// so artifacts are transferred in the background (upload after a step
    /// completes, download before a cached artifact is consumed).
    pub fn remote_artifacts(&self) -> bool {
        fn norm(p: &str) -> &str {
            p.trim_start_matches("./").trim_end_matches('/')
        }
        norm(&self.artifact_root) != norm(&self.local_artifact_dir)
    }

    /// For `get` and `run` on a machine with a server configured (with or without `--local`):
    /// take no metadata backups. The server is the ledger and backs up its own database; a
    /// client's copies would land in the server's backup set, where they rotate the server's
    /// own out and are candidates for a restore of the server (DIRECTION.md, "Store and
    /// backup": the store is a backup only for a machine without a server). `barca serve` does
    /// not call this, whatever its `[server] url`.
    pub fn as_server_client(&mut self) {
        if self.server_url.is_some() {
            self.backup_uri = None;
        }
    }

    /// The line `get`, `run` and `serve` print on stderr at startup, when the environment
    /// comes from `default_env` in barca.toml or a separate artifact store is configured:
    /// either can point a one-off command at another environment's data without a flag
    /// on the command line saying so (#433). `None` otherwise.
    pub fn startup_line(&self) -> Option<String> {
        if self.env_source != EnvSource::DefaultEnv && !self.remote_artifacts() {
            return None;
        }
        Some(self.env_and_store())
    }

    /// The line `serve` prints on stderr at startup, always: [`Self::startup_line`]'s env and
    /// store, then the metadata DB and its format, e.g. `; metadata .barca/metadata.db (db format
    /// 1)`. `format` is `None` when there is no database yet (`serve` creates none at startup)
    /// and `Some(Err(()))` when it cannot be used.
    pub fn serve_startup_line(&self, format: Option<Result<i64, ()>>) -> String {
        let format = match format {
            Some(Ok(n)) => format!("db format {n}"),
            Some(Err(())) => "unusable".to_string(),
            None => "not created yet".to_string(),
        };
        format!(
            "{}; metadata {} ({format})",
            self.env_and_store(),
            self.db_path
        )
    }

    fn env_and_store(&self) -> String {
        let store = if self.remote_artifacts() {
            crate::uri::diagnostic_uri(&self.artifact_root)
        } else {
            format!("local ({})", self.local_artifact_dir)
        };
        format!(
            "[barca] env {} ({}); artifact store {store}",
            self.env,
            self.env_source.describe()
        )
    }
}

/// A path in this environment's local artifact directory, without accessing any store.
pub fn local_artifact(path: &str, artifact_dir: &str) -> bool {
    let Some(path) = crate::uri::local_path(path) else {
        return false;
    };
    let root = Path::new(artifact_dir);
    if path.is_absolute() {
        let Ok(cwd) = std::env::current_dir() else {
            return false;
        };
        let path = normalize_lexically(path);
        let root = normalize_lexically(&cwd.join(root));
        path.starts_with(&root)
            || std::fs::canonicalize(&root).is_ok_and(|real| path.starts_with(real))
    } else {
        normalize_lexically(path).starts_with(normalize_lexically(root))
    }
}

// ─── Project root ────────────────────────────────────────────────────────────

/// The project root: the nearest directory at or above `start` that holds barca.toml.
/// `None` when there is none, in which case the caller's cwd is the root.
pub fn find_root(start: &Path) -> Option<PathBuf> {
    start
        .ancestors()
        .find(|dir| dir.join(CONFIG_FILE).is_file())
        .map(Path::to_path_buf)
}

/// Re-express a path typed in `cwd` relative to `root` (an ancestor of `cwd`, or `cwd`
/// itself), so it still names the same file once the process changes into `root`. An absolute
/// path inside the root becomes root-relative too, so node ids do not depend on how a file was
/// spelled; an absolute path outside the root is unchanged.
/// `.` and `..` are resolved lexically: `sub` + `../p.py` is `p.py`, the spelling a user in the
/// root would type, so node ids built from it match.
pub fn rebase_onto_root(path: &Path, cwd: &Path, root: &Path) -> PathBuf {
    if path.is_absolute() {
        let canon = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        return match canon(path).strip_prefix(canon(root)) {
            Ok(rel) if !rel.as_os_str().is_empty() => rel.to_path_buf(),
            Ok(_) => PathBuf::from("."),
            Err(_) => path.to_path_buf(),
        };
    }
    let rel_cwd = cwd.strip_prefix(root).unwrap_or(Path::new(""));
    normalize_lexically(&rel_cwd.join(path))
}

pub fn normalize_lexically(path: &Path) -> PathBuf {
    let mut out: Vec<Component> = Vec::new();
    for c in path.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => match out.last() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                _ => out.push(c),
            },
            other => out.push(other),
        }
    }
    if out.is_empty() {
        return PathBuf::from(".");
    }
    out.iter().collect()
}

// ─── Loading ─────────────────────────────────────────────────────────────────

/// Read ./barca.toml if present. Parse errors are hard errors.
pub fn load_toml(cwd: &Path) -> Result<Option<BarcaToml>, BarcaError> {
    let path = cwd.join(CONFIG_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(&path)
        .map_err(|e| BarcaError::Other(format!("failed to read {}: {e}", path.display())))?;
    let parsed: BarcaToml = toml::from_str(&text)
        .map_err(|e| BarcaError::Usage(format!("invalid {}: {e}", path.display())))?;
    Ok(Some(parsed))
}

/// Whether `--env` (or `BARCA_ENV`) is required, and the setting that says so:
/// `BARCA_REQUIRE_ENV` (`1`/`true`/`yes` or `0`/`false`/`no`) > `require_env` in barca.toml.
fn require_env(vars: Vars<'_>, file: Option<bool>) -> Result<Option<&'static str>, BarcaError> {
    if let Some(raw) = vars.get("BARCA_REQUIRE_ENV") {
        return match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" => Ok(Some("BARCA_REQUIRE_ENV")),
            "0" | "false" | "no" => Ok(None),
            _ => Err(BarcaError::Usage(format!(
                "invalid BARCA_REQUIRE_ENV '{raw}' (expected 1 or 0)"
            ))),
        };
    }
    Ok((file == Some(true)).then_some("require_env = true in barca.toml"))
}

/// The environments this project has data for under `cwd`: `default` when `.barca/metadata.db`
/// exists, and every directory of `.barca/envs/`, sorted.
pub fn known_envs(cwd: &Path) -> Vec<String> {
    let barca = cwd.join(".barca");
    let mut out: Vec<String> = std::fs::read_dir(barca.join("envs"))
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.path().is_dir())
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|name| valid_env_name(name))
        .collect();
    if barca.join("metadata.db").is_file() && !out.iter().any(|e| e == DEFAULT_ENV) {
        out.push(DEFAULT_ENV.to_string());
    }
    out.sort();
    out
}

fn valid_env_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// Where configuration reads its `BARCA_*` environment variables.
///
/// Barca reads the process environment ([`Vars::Process`]). Tests pass fixed values
/// ([`Vars::Fixed`], [`Vars::NONE`]) rather than setting process variables: a crate's tests run
/// on parallel threads of one process, so a test that sets a variable changes what every other
/// test's configuration resolves to while it runs (#800).
#[derive(Clone, Copy, Debug)]
pub enum Vars<'a> {
    /// The process environment.
    Process,
    /// Exactly these variables, as `(name, value)`; any other is unset.
    Fixed(&'a [(&'a str, &'a str)]),
}

impl Vars<'static> {
    /// No variable set.
    pub const NONE: Self = Vars::Fixed(&[]);
}

impl Vars<'_> {
    /// The value as set: `NotPresent` when unset, `NotUnicode` when it is not UTF-8.
    fn var(self, name: &str) -> Result<String, std::env::VarError> {
        match self {
            Vars::Process => std::env::var(name),
            Vars::Fixed(vars) => vars
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
                .ok_or(std::env::VarError::NotPresent),
        }
    }

    /// The value when it is set and not empty.
    fn get(self, name: &str) -> Option<String> {
        self.var(name).ok().filter(|v| !v.is_empty())
    }
}

fn join_uri(base: &str, segment: &str) -> String {
    format!("{}/{}", base.trim_end_matches('/'), segment)
}

/// Resolve the effective configuration. `cli_env` is the `--env` flag.
/// Does not create any directories — see [`crate::layout::ensure_env_dirs`].
pub fn resolve(cli_env: Option<&str>) -> Result<ResolvedConfig, BarcaError> {
    let cwd = std::env::current_dir()
        .map_err(|e| BarcaError::Other(format!("cannot determine cwd: {e}")))?;
    resolve_in(cli_env, &cwd)
}

/// Testable variant with an explicit cwd for barca.toml discovery.
pub fn resolve_in(cli_env: Option<&str>, cwd: &Path) -> Result<ResolvedConfig, BarcaError> {
    resolve_with(cli_env, cwd, Vars::Process)
}

/// `[server] admission` and `[server] scheduled_max_wait_seconds` (#1003).
fn server_admission(server: Option<&ServerToml>) -> Result<ServerAdmission, BarcaError> {
    let admission = server.and_then(|s| s.admission.as_ref());
    let max_wait = server.and_then(|s| s.scheduled_max_wait_seconds.as_ref());
    let max_wait_secs = match max_wait {
        None => DEFAULT_SCHEDULED_MAX_WAIT_SECS,
        Some(toml::Value::Integer(n)) if *n >= 1 => *n as u64,
        Some(other) => {
            return Err(BarcaError::Usage(format!(
                "[server] scheduled_max_wait_seconds: expected a whole number of seconds of at \
                 least 1, got {other}"
            )));
        }
    };
    match admission.map(|v| v.as_str()) {
        None | Some(Some("requested_first")) => {
            Ok(ServerAdmission::RequestedFirst { max_wait_secs })
        }
        Some(Some("first_come")) if max_wait.is_some() => Err(BarcaError::Usage(
            "[server] scheduled_max_wait_seconds applies only to admission = \"requested_first\"; \
             remove it or the admission = \"first_come\" line"
                .to_string(),
        )),
        Some(Some("first_come")) => Ok(ServerAdmission::FirstCome),
        Some(_) => Err(BarcaError::Usage(format!(
            "[server] admission: expected \"requested_first\" or \"first_come\", got {}",
            admission.expect("matched Some")
        ))),
    }
}

/// `[server] scheduled_share` (#1105), in thousandths.
fn server_scheduled_share(
    server: Option<&ServerToml>,
    admission: ServerAdmission,
) -> Result<u16, BarcaError> {
    let Some(set) = server.and_then(|s| s.scheduled_share.as_ref()) else {
        return Ok(match admission {
            ServerAdmission::RequestedFirst { .. } => DEFAULT_SCHEDULED_SHARE_PERMILLE,
            ServerAdmission::FirstCome => 0,
        });
    };
    let share = match set {
        toml::Value::Float(f) => *f,
        toml::Value::Integer(n) => *n as f64,
        _ => f64::NAN,
    };
    if !(0.0..=1.0).contains(&share) {
        return Err(BarcaError::Usage(format!(
            "[server] scheduled_share: expected a number from 0 to 1 (0.25 is a quarter), got \
             {set}"
        )));
    }
    if admission == ServerAdmission::FirstCome {
        return Err(BarcaError::Usage(
            "[server] scheduled_share applies only to admission = \"requested_first\"; remove \
             it or the admission = \"first_come\" line"
                .to_string(),
        ));
    }
    Ok((share * 1000.0).round() as u16)
}

/// [`resolve_in`] reading the `BARCA_*` variables from `vars`. Tests pass [`Vars::NONE`] or
/// [`Vars::Fixed`], so that what they resolve does not depend on the process environment.
pub fn resolve_with(
    cli_env: Option<&str>,
    cwd: &Path,
    vars: Vars<'_>,
) -> Result<ResolvedConfig, BarcaError> {
    let file = load_toml(cwd)?.unwrap_or_default();
    let remote = file.remote.unwrap_or_default();
    let drain_timeout_secs = file
        .server
        .as_ref()
        .and_then(|server| server.drain_timeout)
        .unwrap_or(DEFAULT_DRAIN_TIMEOUT_SECS);
    let server_auth = match vars.var("BARCA_SERVER_AUTH") {
        Ok(raw) => raw.parse().map_err(BarcaError::Usage)?,
        Err(std::env::VarError::NotPresent) => file
            .server
            .as_ref()
            .and_then(|server| server.auth)
            .unwrap_or_default(),
        Err(_) => {
            return Err(BarcaError::Usage(
                "BARCA_SERVER_AUTH must be off or token".into(),
            ));
        }
    };
    let server_allowed_hosts: Vec<String> = file
        .server
        .as_ref()
        .and_then(|server| server.allowed_hosts.as_ref())
        .into_iter()
        .flatten()
        .map(|host| host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase())
        .collect();
    for host in &server_allowed_hosts {
        if host.len() > 253
            || host.split('.').any(|label| {
                label.is_empty()
                    || label.len() > 63
                    || label.starts_with('-')
                    || label.ends_with('-')
                    || !label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
        {
            return Err(BarcaError::Usage(
                "[server] allowed_hosts entries must be DNS host names without a scheme, port, path or wildcard".into(),
            ));
        }
    }
    let server_max_runs = file.server.as_ref().and_then(|server| server.max_runs);
    if server_max_runs == Some(0) {
        return Err(BarcaError::Usage(
            "[server] max_runs must be at least 1 (the runs barca serve executes at once)"
                .to_string(),
        ));
    }
    let server_capacity = match file.server.as_ref().and_then(|s| s.capacity.as_ref()) {
        None => None,
        Some(toml::Value::Integer(n)) if *n >= 1 => Some((*n as usize, "[server] capacity")),
        Some(other) => {
            return Err(BarcaError::Usage(format!(
                "[server] capacity: expected a whole number of at least 1, got {other}"
            )));
        }
    };
    let server_run_timeout_secs = match file
        .server
        .as_ref()
        .and_then(|s| s.run_timeout_seconds.as_ref())
    {
        None => None,
        Some(toml::Value::Integer(n)) if *n >= 0 => {
            Some((*n as u64, "[server] run_timeout_seconds"))
        }
        Some(other) => {
            return Err(BarcaError::Usage(format!(
                "[server] run_timeout_seconds: expected a whole number of seconds (0 for no \
                 limit), got {other}"
            )));
        }
    };

    let server_admission = server_admission(file.server.as_ref())?;
    let server_scheduled_share_permille =
        server_scheduled_share(file.server.as_ref(), server_admission)?;
    let server_memory_budget = server_memory_budget(vars, file.server.as_ref())?;

    // env name: CLI > BARCA_ENV > default_env in toml > "default"
    let (env, env_source) = match (cli_env, vars.get("BARCA_ENV"), file.default_env) {
        (Some(flag), _, _) => (flag.to_string(), EnvSource::Flag),
        (None, Some(var), _) => (var, EnvSource::EnvVar),
        (None, None, Some(toml)) => (toml, EnvSource::DefaultEnv),
        (None, None, None) => (DEFAULT_ENV.to_string(), EnvSource::BuiltIn),
    };
    if !valid_env_name(&env) {
        return Err(BarcaError::Usage(format!(
            "invalid environment name '{env}' — allowed characters: A-Z a-z 0-9 . _ -"
        )));
    }
    let chosen = matches!(env_source, EnvSource::Flag | EnvSource::EnvVar);
    if !chosen {
        let known = known_envs(cwd);
        let named = |known: &[String]| {
            if known.is_empty() {
                "none yet".to_string()
            } else {
                known.join(", ")
            }
        };
        if let Some(source) = require_env(vars, file.require_env)? {
            return Err(BarcaError::Usage(format!(
                "no environment given, and {source} requires one: pass --env NAME or set \
                 BARCA_ENV (environments here: {})",
                named(&known)
            )));
        }
        if known.len() > 1 {
            static NOTED: std::sync::Once = std::sync::Once::new();
            NOTED.call_once(|| {
                crate::errln!(
                    "[barca] note: no --env given, so this uses env {env} ({}); this project has \
                     {} environments ({}). Pass --env NAME or set BARCA_ENV; require_env = true \
                     in barca.toml (or BARCA_REQUIRE_ENV=1) makes it required",
                    env_source.describe(),
                    known.len(),
                    named(&known)
                );
            });
        }
    }

    let (cache_max_size, cache_max_size_source) = cache_max_size(vars, file.cache.as_ref())?;
    let cache_metadata_max_size = cache_metadata_max_size(vars, file.cache.as_ref())?;
    let sink_staging_max_size = sink_staging_max_size(vars, file.execution.as_ref())?;
    let capacity = capacity_setting_with(vars, file.execution.as_ref())?;
    let pool_size = pool_setting_with(vars, file.execution.as_ref())?;
    let memory_budget = execution_memory_budget(vars, file.execution.as_ref())?;
    removed_settings(vars, &remote)?;
    let backup_interval = match vars.var("BARCA_BACKUP_INTERVAL") {
        Ok(raw) => BackupInterval::parse(&raw)
            .map_err(|e| BarcaError::Usage(format!("BARCA_BACKUP_INTERVAL: {e}")))?,
        Err(std::env::VarError::NotPresent) => {
            BackupInterval::parse(remote.backup_interval.as_deref().unwrap_or("1m"))?
        }
        Err(_) => {
            return Err(BarcaError::Usage(
                "BARCA_BACKUP_INTERVAL must be UTF-8".into(),
            ));
        }
    };

    match vars.get("BARCA_REMOTE").as_deref() {
        Some("off") => {
            let local = crate::layout::env_local_paths(&env);
            return Ok(ResolvedConfig {
                project_root: cwd.to_path_buf(),
                remote_off: true,
                env,
                env_source,
                db_path: local.db_path,
                artifact_root: local.artifact_dir.clone(),
                local_artifact_dir: local.artifact_dir,
                transfer_concurrency: 4,
                transfer_timeout_secs: 600,
                backup_uri: None,
                backup_interval,
                storage_options_json: None,
                cache_max_size,
                cache_max_size_source,
                cache_metadata_max_size,
                sink_staging_max_size,
                drain_timeout_secs,
                server_max_runs,
                server_auth,
                server_allowed_hosts,
                server_capacity,
                server_admission,
                server_scheduled_share_permille,
                server_memory_budget,
                server_run_timeout_secs,
                server_url: vars.get("BARCA_SERVER").or_else(|| {
                    file.server
                        .as_ref()
                        .and_then(|s| s.url.clone())
                        .filter(|u| !u.is_empty())
                }),
                capacity,
                pool_size,
                memory_budget,
                ledger: None,
                check_store: false,
            });
        }
        Some(other) => {
            return Err(BarcaError::Usage(format!(
                "invalid BARCA_REMOTE '{other}' (expected \"off\" or an unset/empty value)"
            )));
        }
        None => {}
    }

    // remote root: BARCA_REMOTE_URI > [remote].uri
    let remote_uri = vars.get("BARCA_REMOTE_URI").or(remote.uri);

    // Local layout (default env keeps the legacy paths — zero migration).
    let local = crate::layout::env_local_paths(&env);

    // artifacts: BARCA_ARTIFACT_URI (0.4.0 back-compat, literal) >
    //            [remote].artifacts_uri (literal) > {uri}/{env}/artifacts > local
    let artifact_env_override = vars.get("BARCA_ARTIFACT_URI");
    if artifact_env_override.is_some() && env != DEFAULT_ENV {
        crate::errln!(
            "[barca] warning: BARCA_ARTIFACT_URI is set — it is used literally and \
             bypasses the '{env}' environment prefix for artifacts"
        );
    }
    let artifact_root = artifact_env_override
        .or(remote.artifacts_uri)
        .or_else(|| {
            remote_uri
                .as_deref()
                .map(|u| join_uri(u, &format!("{env}/artifacts")))
        })
        .unwrap_or_else(|| local.artifact_dir.clone());

    // metadata backups: {uri}/{env}/state/backups, only with a remote root (RFC-0009).
    let backup_uri = remote_uri
        .as_deref()
        .map(|u| join_uri(u, &format!("{env}/state/backups")));

    let server_url = vars.get("BARCA_SERVER").or_else(|| {
        file.server
            .as_ref()
            .and_then(|s| s.url.clone())
            .filter(|u| !u.is_empty())
    });

    let transfer_concurrency = match vars.get("BARCA_TRANSFER_CONCURRENCY") {
        Some(v) => v.parse::<usize>().ok().filter(|&n| n > 0).ok_or_else(|| {
            BarcaError::Other(format!(
                "invalid BARCA_TRANSFER_CONCURRENCY '{v}' (expected a positive integer)"
            ))
        })?,
        None => match remote.transfer_concurrency {
            Some(0) => {
                return Err(BarcaError::Other(
                    "[remote].transfer_concurrency must be at least 1".to_string(),
                ));
            }
            Some(n) => n,
            None => 4,
        },
    };

    let transfer_timeout_secs = match vars.get("BARCA_TRANSFER_TIMEOUT") {
        Some(v) => v.parse::<u64>().ok().filter(|&n| n > 0).ok_or_else(|| {
            BarcaError::Other(format!(
                "invalid BARCA_TRANSFER_TIMEOUT '{v}' (expected a positive number of seconds)"
            ))
        })?,
        None => match remote.transfer_timeout {
            Some(0) => {
                return Err(BarcaError::Other(
                    "[remote].transfer_timeout must be at least 1 second".to_string(),
                ));
            }
            Some(n) => n,
            None => 600,
        },
    };

    let storage_options_json = merge_storage_options(vars, remote.storage_options.as_ref())?;

    Ok(ResolvedConfig {
        project_root: cwd.to_path_buf(),
        remote_off: false,
        env,
        env_source,
        db_path: local.db_path,
        artifact_root,
        local_artifact_dir: local.artifact_dir,
        transfer_concurrency,
        transfer_timeout_secs,
        backup_uri,
        backup_interval,
        storage_options_json,
        cache_max_size,
        cache_max_size_source,
        cache_metadata_max_size,
        sink_staging_max_size,
        drain_timeout_secs,
        server_max_runs,
        server_auth,
        server_allowed_hosts,
        server_capacity,
        server_admission,
        server_scheduled_share_permille,
        server_memory_budget,
        server_run_timeout_secs,
        server_url,
        capacity,
        pool_size,
        memory_budget,
        ledger: None,
        check_store: false,
    })
}

/// `BARCA_CACHE_MAX_SIZE` > `[cache] max_size` > [`crate::cache_size::DEFAULT`], and which one it
/// was. An invalid value is a usage error naming where it came from.
fn cache_max_size(
    vars: Vars<'_>,
    file: Option<&CacheToml>,
) -> Result<(crate::cache_size::MaxSize, &'static str), BarcaError> {
    let parse = |raw: &str, source: &'static str| {
        crate::cache_size::parse(raw)
            .map(|size| (size, source))
            .map_err(|e| BarcaError::Usage(format!("{source}: {e}")))
    };
    if let Some(raw) = vars.get("BARCA_CACHE_MAX_SIZE") {
        return parse(&raw, "BARCA_CACHE_MAX_SIZE");
    }
    match file.and_then(|c| c.max_size.as_ref()) {
        None => Ok((crate::cache_size::DEFAULT, "default")),
        Some(toml::Value::String(raw)) => parse(raw, "[cache] max_size"),
        Some(toml::Value::Integer(n)) => parse(&n.to_string(), "[cache] max_size"),
        Some(other) => Err(BarcaError::Usage(format!(
            "[cache] max_size: expected a string such as \"20GB\", \"10%\" or \"off\", or a \
             number of bytes, got {other}"
        ))),
    }
}

/// `BARCA_CACHE_METADATA_MAX_SIZE` > `[cache] metadata_max_size` > `None` (the share follows
/// `max_size`). Same grammar as `max_size`; an invalid value is a usage error naming its source.
fn cache_metadata_max_size(
    vars: Vars<'_>,
    file: Option<&CacheToml>,
) -> Result<Option<crate::cache_size::MaxSize>, BarcaError> {
    const KEY: &str = "[cache] metadata_max_size";
    let parse = |raw: &str, source: &str| {
        crate::cache_size::parse(raw)
            .map(Some)
            .map_err(|e| BarcaError::Usage(format!("{source}: {e}")))
    };
    if let Some(raw) = vars.get("BARCA_CACHE_METADATA_MAX_SIZE") {
        return parse(&raw, "BARCA_CACHE_METADATA_MAX_SIZE");
    }
    match file.and_then(|c| c.metadata_max_size.as_ref()) {
        None => Ok(None),
        Some(toml::Value::String(raw)) => parse(raw, KEY),
        Some(toml::Value::Integer(n)) => parse(&n.to_string(), KEY),
        Some(other) => Err(BarcaError::Usage(format!(
            "{KEY}: expected a string such as \"2GB\", \"1%\" or \"off\", or a number of \
             bytes, got {other}"
        ))),
    }
}

/// The default of `[execution] sink_staging_max_size`.
pub const SINK_STAGING_DEFAULT: crate::cache_size::MaxSize =
    crate::cache_size::MaxSize::Bytes(8 << 30);

fn sink_staging_max_size(
    vars: Vars<'_>,
    file: Option<&ExecutionToml>,
) -> Result<crate::cache_size::MaxSize, BarcaError> {
    const KEY: &str = "[execution] sink_staging_max_size";
    let parse = |raw: &str, source: &str| {
        crate::cache_size::parse(raw).map_err(|e| {
            BarcaError::Usage(format!("{source}: {}", e.replace("cache size", "size")))
        })
    };
    if let Some(raw) = vars.get("BARCA_SINK_STAGING_MAX_SIZE") {
        return parse(&raw, "BARCA_SINK_STAGING_MAX_SIZE");
    }
    match file.and_then(|e| e.sink_staging_max_size.as_ref()) {
        None => Ok(SINK_STAGING_DEFAULT),
        Some(toml::Value::String(raw)) => parse(raw, KEY),
        Some(toml::Value::Integer(n)) => parse(&n.to_string(), KEY),
        Some(other) => Err(BarcaError::Usage(format!(
            "{KEY}: expected a string such as \"20GB\", \"10%\" or \"off\", or a number of \
             bytes, got {other}"
        ))),
    }
}

/// Refuse the settings of the shared history, which 0.26.0 removed (RFC-0009), by name: a
/// project that still sets one must learn that it no longer shares anything, rather than have
/// it silently ignored.
fn removed_settings(vars: Vars<'_>, remote: &RemoteToml) -> Result<(), BarcaError> {
    let toml_keys = [
        ("state", remote.state.is_some()),
        ("state_uri", remote.state_uri.is_some()),
        ("push_retries", remote.push_retries.is_some()),
    ];
    let env_vars = ["BARCA_STATE", "BARCA_STATE_URI", "BARCA_PUSH_RETRIES"];
    let what = toml_keys
        .iter()
        .find(|(_, set)| *set)
        .map(|(key, _)| format!("`[remote] {key}` in {CONFIG_FILE}"))
        .or_else(|| {
            env_vars
                .iter()
                .find(|var| vars.get(var).is_some())
                .map(|var| format!("the environment variable {var}"))
        });
    match what {
        None => Ok(()),
        Some(what) => Err(BarcaError::Usage(format!(
            "{what} is no longer supported: barca {SHARED_HISTORY_REMOVED_IN} removed the shared \
             history (`optimistic` mode, pull-before-run and the conditional push; RFC-0009).\n\
             Remove it: a remote store is now this machine's backup and read-through cache, with \
             no setting. To share state between machines, use a server (RFC-0007). See `barca \
             docs remote`."
        ))),
    }
}

/// Merge `[remote.storage_options.*]` with `BARCA_STORAGE_OPTIONS` (env keys
/// win per protocol, per key). Returns the merged JSON string, or None when
/// both sources are empty.
fn merge_storage_options(
    vars: Vars<'_>,
    from_toml: Option<&toml::Table>,
) -> Result<Option<String>, BarcaError> {
    let mut merged: BTreeMap<String, BTreeMap<String, serde_json::Value>> = BTreeMap::new();

    if let Some(table) = from_toml {
        for (protocol, opts) in table {
            let toml::Value::Table(opts) = opts else {
                return Err(BarcaError::Usage(format!(
                    "[remote.storage_options.{protocol}] must be a table of options"
                )));
            };
            let entry = merged.entry(protocol.clone()).or_default();
            for (k, v) in opts {
                let json = serde_json::to_value(v.clone()).map_err(|e| {
                    BarcaError::Usage(format!("storage_options.{protocol}.{k}: {e}"))
                })?;
                entry.insert(k.clone(), json);
            }
        }
    }

    if let Some(raw) = vars.get("BARCA_STORAGE_OPTIONS") {
        let parsed: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
            BarcaError::Usage(format!("BARCA_STORAGE_OPTIONS is not valid JSON: {e}"))
        })?;
        let serde_json::Value::Object(by_protocol) = parsed else {
            return Err(BarcaError::Usage(
                "BARCA_STORAGE_OPTIONS must be a JSON object keyed by protocol".to_string(),
            ));
        };
        for (protocol, opts) in by_protocol {
            let serde_json::Value::Object(opts) = opts else {
                return Err(BarcaError::Usage(format!(
                    "BARCA_STORAGE_OPTIONS[{protocol:?}] must be a JSON object"
                )));
            };
            let entry = merged.entry(protocol).or_default();
            for (k, v) in opts {
                entry.insert(k, v); // env wins
            }
        }
    }

    if merged.is_empty() {
        return Ok(None);
    }
    Ok(Some(serde_json::to_string(&merged).map_err(|e| {
        BarcaError::Other(format!("storage options serialize: {e}"))
    })?))
}

// ─── Server ──────────────────────────────────────────────────────────────────

/// Where a configured server URL came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerSource {
    /// `BARCA_SERVER`.
    EnvVar,
    /// `[server] url` in barca.toml.
    Toml,
}

impl ServerSource {
    pub fn describe(self) -> &'static str {
        match self {
            ServerSource::EnvVar => "BARCA_SERVER",
            ServerSource::Toml => "[server] url in barca.toml",
        }
    }
}

/// The configured server: `BARCA_SERVER` (non-empty) > `[server] url` in the barca.toml at the
/// project root above `cwd`. `None` when neither is set. The URL is not checked here; see
/// [`check_server_url`].
pub fn configured_server(cwd: &Path) -> Result<Option<(String, ServerSource)>, BarcaError> {
    configured_server_with(cwd, Vars::Process)
}

fn configured_server_with(
    cwd: &Path,
    vars: Vars<'_>,
) -> Result<Option<(String, ServerSource)>, BarcaError> {
    if let Some(url) = vars.get("BARCA_SERVER") {
        return Ok(Some((url, ServerSource::EnvVar)));
    }
    let root = find_root(cwd).unwrap_or_else(|| cwd.to_path_buf());
    let url = load_toml(&root)?
        .and_then(|t| t.server)
        .and_then(|s| s.url)
        .filter(|u| !u.is_empty());
    Ok(url.map(|u| (u, ServerSource::Toml)))
}

/// The default of `[server] request_timeout_seconds`.
pub const DEFAULT_REQUEST_TIMEOUT_SECS: u64 = 30;
/// The default of `[server] health_timeout_seconds`.
pub const DEFAULT_HEALTH_TIMEOUT_SECS: u64 = 5;

/// How long the CLI waits on a server, in seconds (#1082).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientWaits {
    /// One request: `BARCA_SERVER_REQUEST_TIMEOUT` > `[server] request_timeout_seconds` > 30.
    pub request_secs: u64,
    /// This project's server's `GET /health`: `BARCA_SERVER_HEALTH_TIMEOUT` >
    /// `[server] health_timeout_seconds` > 5.
    pub health_secs: u64,
}

/// [`ClientWaits`] for a command run in `cwd` (barca.toml at or above it). A value that is not
/// a whole number of seconds of at least 1 is a usage error naming where it came from.
pub fn client_waits(cwd: &Path) -> Result<ClientWaits, BarcaError> {
    client_waits_with(cwd, Vars::Process)
}

fn client_waits_with(cwd: &Path, vars: Vars<'_>) -> Result<ClientWaits, BarcaError> {
    let mut server: Option<ServerToml> = None;
    let mut loaded = false;
    let mut one = |var: &str, key: &str, default: u64| -> Result<u64, BarcaError> {
        let bad = |source: &str, got: &str| {
            BarcaError::Usage(format!(
                "{source}: expected a whole number of seconds of at least 1, got {got}"
            ))
        };
        if let Some(raw) = vars.get(var) {
            return match raw.trim().parse::<u64>() {
                Ok(n) if n >= 1 => Ok(n),
                _ => Err(bad(var, &format!("'{raw}'"))),
            };
        }
        if !loaded {
            let root = find_root(cwd).unwrap_or_else(|| cwd.to_path_buf());
            server = load_toml(&root)?.and_then(|t| t.server);
            loaded = true;
        }
        let value = server.as_ref().and_then(|s| match key {
            "request_timeout_seconds" => s.request_timeout_seconds.clone(),
            _ => s.health_timeout_seconds.clone(),
        });
        match value {
            None => Ok(default),
            Some(toml::Value::Integer(n)) if n >= 1 => Ok(n as u64),
            Some(other) => Err(bad(&format!("[server] {key}"), &other.to_string())),
        }
    };
    Ok(ClientWaits {
        request_secs: one(
            "BARCA_SERVER_REQUEST_TIMEOUT",
            "request_timeout_seconds",
            DEFAULT_REQUEST_TIMEOUT_SECS,
        )?,
        health_secs: one(
            "BARCA_SERVER_HEALTH_TIMEOUT",
            "health_timeout_seconds",
            DEFAULT_HEALTH_TIMEOUT_SECS,
        )?,
    })
}

/// The socket of a `barca serve` running in this project (the cwd is its root), for the
/// environment a command with `--env cli_env` would use, when the file exists. With no server
/// this costs one `stat` when the environment is named (`--env`, `BARCA_ENV`), and two when it
/// is not (`.barca/envs`, which only a project with a named environment has, then the socket):
/// barca.toml's `default_env` is read only in a project that has named environments.
pub fn project_server_socket(cli_env: Option<&str>) -> Option<PathBuf> {
    let named = match cli_env {
        Some(env) => Some(env.to_string()),
        None => Vars::Process.get("BARCA_ENV"),
    };
    let env = match named {
        Some(env) => env,
        None if !Path::new(".barca").join("envs").is_dir() => DEFAULT_ENV.to_string(),
        None => load_toml(Path::new("."))
            .ok()
            .flatten()
            .and_then(|t| t.default_env)
            .unwrap_or_else(|| DEFAULT_ENV.to_string()),
    };
    if !valid_env_name(&env) {
        return None;
    }
    let socket = crate::layout::serve_socket_path(&crate::layout::env_local_paths(&env).db_path);
    std::fs::symlink_metadata(&socket).is_ok().then_some(socket)
}

/// A server URL as barca uses it: `http://` or `https://`, without a trailing `/` (a proxy
/// prefix such as `https://host/barca` is kept). `what` names where it came from, for the error.
pub fn check_server_url(url: &str, what: &str) -> Result<String, BarcaError> {
    let trimmed = url.trim().trim_end_matches('/');
    let rest = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"));
    match rest {
        Some(host) if !host.is_empty() && !host.starts_with('/') => Ok(trimmed.to_string()),
        _ => Err(BarcaError::Usage(format!(
            "{what}: '{}' is not a server URL\nGive the URL of a running `barca serve`, starting with http:// or https://, e.g. https://barca.example.com.",
            crate::uri::diagnostic_url(url)
        ))),
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    /// `[cache] metadata_max_size` and `BARCA_CACHE_METADATA_MAX_SIZE` (#1082): the variable
    /// wins, the grammar is `max_size`'s, and a bad value is a usage error naming its source.
    #[test]
    fn metadata_max_size_is_read_from_the_file_and_the_environment() {
        use crate::cache_size::MaxSize;
        let file = |raw: &str| -> super::CacheToml { toml::from_str(raw).unwrap() };
        let read =
            |vars, cache: Option<&super::CacheToml>| super::cache_metadata_max_size(vars, cache);
        assert_eq!(read(super::Vars::NONE, None).unwrap(), None);
        let two = file("metadata_max_size = \"2GiB\"");
        assert_eq!(
            read(super::Vars::NONE, Some(&two)).unwrap(),
            Some(MaxSize::Bytes(2 << 30))
        );
        assert_eq!(
            read(super::Vars::NONE, Some(&file("metadata_max_size = 5000"))).unwrap(),
            Some(MaxSize::Bytes(5000))
        );
        let env = super::Vars::Fixed(&[("BARCA_CACHE_METADATA_MAX_SIZE", "off")]);
        assert_eq!(read(env, Some(&two)).unwrap(), Some(MaxSize::Off));
        let bad = super::Vars::Fixed(&[("BARCA_CACHE_METADATA_MAX_SIZE", "lots")]);
        let Err(super::BarcaError::Usage(msg)) = read(bad, None) else {
            panic!("a usage error")
        };
        assert!(
            msg.starts_with("BARCA_CACHE_METADATA_MAX_SIZE: invalid cache size"),
            "{msg}"
        );
        let Err(super::BarcaError::Usage(msg)) =
            read(super::Vars::NONE, Some(&file("metadata_max_size = \"0%\"")))
        else {
            panic!("a usage error")
        };
        assert!(msg.starts_with("[cache] metadata_max_size:"), "{msg}");
    }

    /// `[server] request_timeout_seconds` / `health_timeout_seconds` and their variables
    /// (#1082): the variable wins, the defaults are 30 and 5, and a value that is not a whole
    /// number of seconds of at least 1 is a usage error naming its source.
    #[test]
    fn client_waits_are_read_from_the_file_and_the_environment() {
        use super::{ClientWaits, Vars, client_waits_with};
        let dir = tempfile::tempdir().unwrap();
        let waits = |vars: Vars<'_>| client_waits_with(dir.path(), vars);
        let defaults = ClientWaits {
            request_secs: 30,
            health_secs: 5,
        };
        assert_eq!(waits(Vars::NONE).unwrap(), defaults);
        std::fs::write(
            dir.path().join("barca.toml"),
            "[server]\nrequest_timeout_seconds = 300\nhealth_timeout_seconds = 20\n",
        )
        .unwrap();
        assert_eq!(
            waits(Vars::NONE).unwrap(),
            ClientWaits {
                request_secs: 300,
                health_secs: 20
            }
        );
        let env = Vars::Fixed(&[("BARCA_SERVER_REQUEST_TIMEOUT", "90")]);
        assert_eq!(waits(env).unwrap().request_secs, 90);
        for raw in ["0", "-1", "1.5", "soon"] {
            let vars = [("BARCA_SERVER_HEALTH_TIMEOUT", raw)];
            let Err(super::BarcaError::Usage(msg)) = waits(Vars::Fixed(&vars)) else {
                panic!("{raw}: a usage error")
            };
            assert!(msg.starts_with("BARCA_SERVER_HEALTH_TIMEOUT:"), "{msg}");
        }
        std::fs::write(
            dir.path().join("barca.toml"),
            "[server]\nrequest_timeout_seconds = \"30s\"\n",
        )
        .unwrap();
        let Err(super::BarcaError::Usage(msg)) = waits(Vars::NONE) else {
            panic!("a usage error")
        };
        assert!(
            msg.starts_with("[server] request_timeout_seconds:"),
            "{msg}"
        );
    }

    #[test]
    fn app_url_follows_datadog_sites() {
        assert_eq!(
            super::datadog_site_app_url("datadoghq.com").as_deref(),
            Some("https://app.datadoghq.com")
        );
        assert_eq!(
            super::datadog_site_app_url("datadoghq.eu").as_deref(),
            Some("https://app.datadoghq.eu")
        );
        assert_eq!(
            super::datadog_site_app_url("us3.datadoghq.com").as_deref(),
            Some("https://us3.datadoghq.com")
        );
        assert_eq!(
            super::datadog_site_app_url(" AP1.datadoghq.com/ ").as_deref(),
            Some("https://ap1.datadoghq.com")
        );
        assert_eq!(
            super::datadog_site_app_url("ddog-gov.com").as_deref(),
            Some("https://app.ddog-gov.com")
        );
        assert_eq!(
            super::datadog_site_app_url("app.datadoghq.com").as_deref(),
            Some("https://app.datadoghq.com")
        );
        assert_eq!(super::datadog_site_app_url(""), None);
        assert_eq!(super::datadog_site_app_url("https://evil.example/x"), None);
        assert_eq!(super::datadog_site_app_url("localhost"), None);
    }

    #[test]
    fn datadog_app_url_prefers_dd_site_then_the_file_then_the_default() {
        use super::{TelemetryToml, Vars, datadog_app_url_with};
        let file = TelemetryToml {
            datadog_site: Some("datadoghq.eu".into()),
        };
        let eu = Some("https://app.datadoghq.eu".to_string());
        assert_eq!(
            datadog_app_url_with(
                Vars::Fixed(&[("DD_SITE", "us5.datadoghq.com")]),
                Some(&file),
                false
            )
            .unwrap(),
            Some("https://us5.datadoghq.com".to_string())
        );
        assert_eq!(
            datadog_app_url_with(Vars::NONE, Some(&file), false).unwrap(),
            eu
        );
        assert_eq!(
            datadog_app_url_with(Vars::NONE, None, true).unwrap(),
            Some("https://app.datadoghq.com".to_string())
        );
        assert_eq!(datadog_app_url_with(Vars::NONE, None, false).unwrap(), None);
        let bad = datadog_app_url_with(Vars::Fixed(&[("DD_SITE", "not a site")]), None, true)
            .unwrap_err()
            .to_string();
        assert!(bad.contains("DD_SITE"), "{bad}");
    }

    use super::*;

    #[test]
    fn find_root_walks_up_to_the_nearest_barca_toml() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("proj");
        let deep = root.join("a").join("b");
        std::fs::create_dir_all(&deep).unwrap();
        assert_eq!(find_root(&deep), None);
        std::fs::write(root.join(CONFIG_FILE), "").unwrap();
        assert_eq!(find_root(&deep), Some(root.clone()));
        assert_eq!(find_root(&root), Some(root.clone()));
        std::fs::write(root.join("a").join(CONFIG_FILE), "").unwrap();
        assert_eq!(find_root(&deep), Some(root.join("a")));
    }

    #[test]
    fn find_root_ignores_a_directory_named_barca_toml() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(tmp.path().join(CONFIG_FILE)).unwrap();
        assert_eq!(find_root(tmp.path()), None);
    }

    #[test]
    fn paths_typed_in_a_subdirectory_are_rebased_onto_the_root() {
        let root = Path::new("/p");
        let rebase =
            |path: &str, cwd: &str| rebase_onto_root(Path::new(path), Path::new(cwd), root);
        assert_eq!(rebase("../x.py", "/p/sub"), PathBuf::from("x.py"));
        assert_eq!(rebase("x.py", "/p/sub"), PathBuf::from("sub/x.py"));
        assert_eq!(rebase("./x.py", "/p"), PathBuf::from("x.py"));
        assert_eq!(rebase("../../x.py", "/p/a/b"), PathBuf::from("x.py"));
        assert_eq!(rebase("../../x.py", "/p/a"), PathBuf::from("../x.py"));
        assert_eq!(rebase("/abs/x.py", "/p/sub"), PathBuf::from("/abs/x.py"));
        assert_eq!(rebase("/p/q/x.py", "/p/sub"), PathBuf::from("q/x.py"));
        assert_eq!(rebase("/p", "/p/sub"), PathBuf::from("."));
        assert_eq!(rebase("..", "/p/sub"), PathBuf::from("."));
    }
    /// Resolve `dir` with no `BARCA_*` variable set, whatever the process environment holds.
    fn resolve_none(cli_env: Option<&str>, dir: &Path) -> Result<ResolvedConfig, BarcaError> {
        resolve_with(cli_env, dir, Vars::NONE)
    }

    /// Resolve `dir` with exactly `vars` set, whatever the process environment holds.
    fn resolve_vars(
        cli_env: Option<&str>,
        dir: &Path,
        vars: &[(&str, &str)],
    ) -> Result<ResolvedConfig, BarcaError> {
        resolve_with(cli_env, dir, Vars::Fixed(vars))
    }

    fn write_toml(dir: &Path, body: &str) {
        std::fs::write(dir.join(CONFIG_FILE), body).unwrap();
    }

    #[test]
    fn backup_interval_defaults_overrides_and_rejects_invalid_values() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            resolve_none(None, dir.path()).unwrap().backup_interval.0,
            Some(std::time::Duration::from_secs(60))
        );
        write_toml(dir.path(), "[remote]\nbackup_interval = \"2h\"\n");
        assert_eq!(
            resolve_none(None, dir.path()).unwrap().backup_interval.0,
            Some(std::time::Duration::from_secs(7200))
        );
        let off = [("BARCA_BACKUP_INTERVAL", "off")];
        assert_eq!(
            resolve_vars(None, dir.path(), &off)
                .unwrap()
                .backup_interval
                .0,
            None
        );
        for raw in ["", "0", "1.2h"] {
            assert!(
                matches!(resolve_vars(None, dir.path(), &[("BARCA_BACKUP_INTERVAL", raw)]), Err(BarcaError::Usage(message)) if message.contains("BARCA_BACKUP_INTERVAL"))
            );
        }
        write_toml(dir.path(), "[remote]\nbackup_interval = 1\n");
        assert!(matches!(
            resolve_none(None, dir.path()),
            Err(BarcaError::Usage(_))
        ));
    }

    #[test]
    fn remote_off_overrides_uris_state_and_remote_options() {
        let dir = tempfile::tempdir().unwrap();
        write_toml(
            dir.path(),
            "[remote]\nuri = \"s3://toml/p\"\ntransfer_concurrency = 0\n",
        );
        let vars = [
            ("BARCA_REMOTE", "off"),
            ("BARCA_REMOTE_URI", "s3://env/p"),
            ("BARCA_ARTIFACT_URI", "s3://literal/artifacts"),
            ("BARCA_STORAGE_OPTIONS", "invalid JSON"),
            ("BARCA_TRANSFER_TIMEOUT", "invalid"),
        ];
        let cfg = resolve_vars(Some("dev"), dir.path(), &vars).unwrap();
        assert!(cfg.remote_off);
        assert!(!cfg.remote_artifacts());
        assert!(cfg.backup_uri.is_none());
        assert!(cfg.storage_options_json.is_none());
        assert!(cfg.artifact_root.contains(".barca/envs/dev/artifacts"));
        assert!(cfg.db_path.contains(".barca/envs/dev/metadata.db"));
    }

    #[test]
    fn server_auth_is_opt_in_and_env_overrides_toml_across_environments() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            resolve_none(None, dir.path()).unwrap().server_auth,
            AuthMode::Off
        );
        write_toml(dir.path(), "[server]\nauth = \"token\"\n");
        let prod = resolve_none(Some("prod"), dir.path()).unwrap();
        assert_eq!(prod.server_auth, AuthMode::Token);
        assert_eq!(prod.project_root, dir.path());
        assert_eq!(
            resolve_vars(None, dir.path(), &[("BARCA_SERVER_AUTH", "off")])
                .unwrap()
                .server_auth,
            AuthMode::Off
        );
        for invalid in ["", "on", "TOKEN", " token "] {
            assert!(matches!(
                resolve_vars(None, dir.path(), &[("BARCA_SERVER_AUTH", invalid)]),
                Err(BarcaError::Usage(_))
            ));
        }
    }

    #[test]
    fn the_server_resolves_env_over_toml_and_an_empty_env_is_unset() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        let configured_server = |vars| configured_server_with(&sub, Vars::Fixed(vars));
        assert!(configured_server(&[]).unwrap().is_none());
        std::fs::write(
            dir.path().join(CONFIG_FILE),
            "[server]\nurl = \"https://toml.example.com/\"\n",
        )
        .unwrap();
        let (url, source) = configured_server(&[]).unwrap().unwrap();
        assert_eq!(
            (url.as_str(), source),
            ("https://toml.example.com/", ServerSource::Toml)
        );
        assert_eq!(
            configured_server(&[("BARCA_SERVER", "")])
                .unwrap()
                .unwrap()
                .1,
            ServerSource::Toml
        );
        let (url, source) = configured_server(&[("BARCA_SERVER", "http://env:8274")])
            .unwrap()
            .unwrap();
        assert_eq!(
            (url.as_str(), source),
            ("http://env:8274", ServerSource::EnvVar)
        );
        std::fs::write(dir.path().join(CONFIG_FILE), "[server]\nport = 1\n").unwrap();
        assert!(
            configured_server(&[]).is_err(),
            "unknown [server] keys are refused"
        );
    }

    #[test]
    fn server_urls_are_http_or_https_and_keep_a_proxy_prefix() {
        assert_eq!(
            check_server_url("https://host.example.com/barca/", "--server").unwrap(),
            "https://host.example.com/barca"
        );
        assert_eq!(
            check_server_url("http://127.0.0.1:8274", "--server").unwrap(),
            "http://127.0.0.1:8274"
        );
        for bad in ["host:8274", "ftp://x", "http://", "https:///x", ""] {
            let err = check_server_url(bad, "BARCA_SERVER")
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("BARCA_SERVER") && err.contains("not a server URL"),
                "{err}"
            );
        }
    }

    #[test]
    fn empty_remote_and_uri_values_retain_configured_storage() {
        let dir = tempfile::tempdir().unwrap();
        write_toml(dir.path(), "[remote]\nuri = \"s3://toml/p\"\n");
        let vars = [
            ("BARCA_REMOTE", ""),
            ("BARCA_REMOTE_URI", ""),
            ("BARCA_ARTIFACT_URI", ""),
        ];
        let cfg = resolve_vars(None, dir.path(), &vars).unwrap();
        assert!(!cfg.remote_off);
        assert!(cfg.artifact_root.starts_with("s3://toml/p/"));
        assert_eq!(
            cfg.backup_uri.as_deref(),
            Some("s3://toml/p/default/state/backups")
        );
    }

    #[test]
    fn remote_switch_rejects_unrequested_modes() {
        let dir = tempfile::tempdir().unwrap();
        for value in ["on", "false", "OFF", "local"] {
            assert!(matches!(
                resolve_vars(None, dir.path(), &[("BARCA_REMOTE", value)]),
                Err(BarcaError::Usage(_))
            ));
        }
    }

    #[test]
    fn local_artifact_scope_handles_relative_absolute_file_and_parent_paths() {
        let root = ".barca/artifacts";
        assert!(local_artifact("./.barca/artifacts/n/h.json", root));
        let abs = std::env::current_dir()
            .unwrap()
            .join(".barca/artifacts/n/h.json");
        assert!(local_artifact(&abs.to_string_lossy(), root));
        assert!(local_artifact(&format!("file://{}", abs.display()), root));
        for path in [
            "s3://b/a/n/h.json",
            ".barca/artifacts-other/n/h.json",
            ".barca/artifacts/../../remote.json",
            "/store/n/h.json",
        ] {
            assert!(!local_artifact(path, root), "{path}");
        }
    }

    #[test]
    fn defaults_without_toml_or_env() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = resolve_none(None, dir.path()).unwrap();
        assert_eq!(cfg.env, "default");
        assert!(cfg.backup_uri.is_none());
        assert_eq!(cfg.local_backup_dir(), Path::new(".barca/backups"));
        assert!(cfg.storage_options_json.is_none());
        assert!(cfg.artifact_root.ends_with(".barca/artifacts"));
        assert!(cfg.db_path.ends_with(".barca/metadata.db"));
    }

    #[test]
    fn the_capacity_is_unset_by_default_and_the_env_var_wins_over_the_toml() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(resolve_none(None, dir.path()).unwrap().capacity, None);
        write_toml(dir.path(), "[execution]\ncapacity = 3\n");
        assert_eq!(
            resolve_none(None, dir.path()).unwrap().capacity,
            Some((3, "[execution] capacity"))
        );
        assert_eq!(
            execution_with(dir.path(), Vars::NONE).unwrap().0,
            Some((3, "[execution] capacity"))
        );
        assert_eq!(
            resolve_vars(None, dir.path(), &[("BARCA_CAPACITY", "5")])
                .unwrap()
                .capacity,
            Some((5, "BARCA_CAPACITY"))
        );
        for bad in ["0", "-1", "two"] {
            let err = resolve_vars(None, dir.path(), &[("BARCA_CAPACITY", bad)]).unwrap_err();
            assert!(matches!(err, BarcaError::Usage(_)), "{bad}: {err}");
            assert!(err.to_string().contains("BARCA_CAPACITY"), "{err}");
        }
        for bad in ["capacity = 0", "capacity = \"4\"", "capacity = 1.5"] {
            write_toml(dir.path(), &format!("[execution]\n{bad}\n"));
            let err = resolve_none(None, dir.path()).unwrap_err().to_string();
            assert!(err.contains("[execution] capacity"), "{bad}: {err}");
        }
    }

    #[test]
    fn memory_budgets_are_off_by_default_take_sizes_and_the_env_vars_win() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = resolve_none(None, dir.path()).unwrap();
        assert_eq!((cfg.memory_budget, cfg.server_memory_budget), (None, None));
        write_toml(
            dir.path(),
            "[execution]\nmemory_budget = \"12GB\"\n[server]\nmemory_budget = 1024\n",
        );
        let cfg = resolve_none(None, dir.path()).unwrap();
        assert_eq!(
            cfg.memory_budget,
            Some((12_000_000_000, "[execution] memory_budget"))
        );
        assert_eq!(
            cfg.server_memory_budget,
            Some((1024, "[server] memory_budget"))
        );
        let cfg = resolve_vars(
            None,
            dir.path(),
            &[
                ("BARCA_MEMORY_BUDGET", "1GiB"),
                ("BARCA_SERVER_MEMORY_BUDGET", "off"),
            ],
        )
        .unwrap();
        assert_eq!(cfg.memory_budget, Some((1 << 30, "BARCA_MEMORY_BUDGET")));
        assert_eq!(cfg.server_memory_budget, None);
        for bad in ["50%", "lots", "0"] {
            let err = resolve_vars(None, dir.path(), &[("BARCA_MEMORY_BUDGET", bad)]).unwrap_err();
            assert!(matches!(err, BarcaError::Usage(_)), "{bad}: {err}");
            assert!(err.to_string().contains("BARCA_MEMORY_BUDGET"), "{err}");
        }
        write_toml(dir.path(), "[execution]\nmemory_budget = 1.5\n");
        let err = resolve_none(None, dir.path()).unwrap_err().to_string();
        assert!(err.contains("[execution] memory_budget"), "{err}");
    }

    #[test]
    fn the_drain_timeout_defaults_to_30_seconds_and_server_drain_timeout_sets_it() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            resolve_none(None, dir.path()).unwrap().drain_timeout_secs,
            30
        );
        write_toml(dir.path(), "[server]\ndrain_timeout = 120\n");
        assert_eq!(
            resolve_none(None, dir.path()).unwrap().drain_timeout_secs,
            120
        );
        assert_eq!(
            resolve_vars(None, dir.path(), &[("BARCA_REMOTE", "off")])
                .unwrap()
                .drain_timeout_secs,
            120
        );
        assert_eq!(
            resolve_none(None, dir.path()).unwrap().server_max_runs,
            None
        );
        write_toml(dir.path(), "[server]\nmax_runs = 2\n");
        assert_eq!(
            resolve_none(None, dir.path()).unwrap().server_max_runs,
            Some(2)
        );
        write_toml(dir.path(), "[server]\nmax_runs = 0\n");
        let err = resolve_none(None, dir.path()).unwrap_err().to_string();
        assert!(err.contains("max_runs"), "{err}");
        write_toml(dir.path(), "[server]\ndrain = 1\n");
        let err = resolve_none(None, dir.path()).unwrap_err().to_string();
        assert!(err.contains("drain"), "{err}");
    }

    #[test]
    fn toml_remote_uri_derives_env_prefixed_layout() {
        let dir = tempfile::tempdir().unwrap();
        write_toml(
            dir.path(),
            r#"
default_env = "dev"
[remote]
uri = "abfss://cont@acct.dfs.core.windows.net/proj"
"#,
        );
        let cfg = resolve_none(None, dir.path()).unwrap();
        assert_eq!(cfg.env, "dev");
        assert_eq!(
            cfg.artifact_root,
            "abfss://cont@acct.dfs.core.windows.net/proj/dev/artifacts"
        );
        assert_eq!(
            cfg.backup_uri.as_deref(),
            Some("abfss://cont@acct.dfs.core.windows.net/proj/dev/state/backups")
        );
        // named env uses env-scoped local db and backups
        assert!(cfg.db_path.contains(".barca/envs/dev/"));
        assert_eq!(cfg.local_backup_dir(), Path::new(".barca/envs/dev/backups"));
    }

    #[test]
    fn require_env_refuses_a_command_without_env_or_barca_env() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(".barca/envs/prod")).unwrap();
        std::fs::create_dir_all(dir.path().join(".barca/envs/staging")).unwrap();
        assert_eq!(known_envs(dir.path()), ["prod", "staging"]);
        write_toml(
            dir.path(),
            "default_env = \"staging\"\nrequire_env = true\n",
        );
        let err = resolve_none(None, dir.path()).unwrap_err().to_string();
        assert!(
            err.contains("require_env = true in barca.toml requires one"),
            "{err}"
        );
        assert!(err.contains("environments here: prod, staging"), "{err}");
        assert_eq!(resolve_none(Some("prod"), dir.path()).unwrap().env, "prod");
        let env = |vars| resolve_vars(None, dir.path(), vars);
        assert_eq!(env(&[("BARCA_ENV", "prod")]).unwrap().env, "prod");
        assert_eq!(env(&[("BARCA_REQUIRE_ENV", "0")]).unwrap().env, "staging");
        assert!(env(&[("BARCA_REQUIRE_ENV", "sometimes")]).is_err());
        write_toml(dir.path(), "");
        let err = env(&[("BARCA_REQUIRE_ENV", "1")]).unwrap_err().to_string();
        assert!(err.contains("BARCA_REQUIRE_ENV requires one"), "{err}");
    }

    #[test]
    fn cli_env_beats_env_var_beats_toml() {
        let dir = tempfile::tempdir().unwrap();
        write_toml(dir.path(), "default_env = \"from-toml\"\n");

        let vars = [("BARCA_ENV", "from-env")];
        let cfg = resolve_vars(None, dir.path(), &vars).unwrap();
        assert_eq!(cfg.env, "from-env");

        let cfg = resolve_vars(Some("from-cli"), dir.path(), &vars).unwrap();
        assert_eq!(cfg.env, "from-cli");
    }

    #[test]
    fn the_startup_line_names_an_env_from_barca_toml_or_a_store() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = resolve_none(None, dir.path()).unwrap();
        assert_eq!(
            cfg.startup_line(),
            None,
            "nothing configured: nothing to say"
        );
        let cfg = resolve_none(Some("prod"), dir.path()).unwrap();
        assert_eq!(
            cfg.startup_line(),
            None,
            "--env on the command line is visible"
        );

        write_toml(dir.path(), "default_env = \"prod\"\n");
        let cfg = resolve_none(None, dir.path()).unwrap();
        assert_eq!(
            cfg.startup_line().unwrap(),
            "[barca] env prod (default_env in barca.toml); artifact store local (.barca/envs/prod/artifacts)"
        );

        write_toml(
            dir.path(),
            "[remote]\nuri = \"s3://user:secret@bucket/proj\"\n",
        );
        let cfg = resolve_none(Some("dev"), dir.path()).unwrap();
        assert_eq!(
            cfg.startup_line().unwrap(),
            "[barca] env dev (--env); artifact store s3://<redacted>@bucket/proj/dev/artifacts"
        );
    }

    #[test]
    fn the_serve_startup_line_adds_the_metadata_db_and_its_format() {
        let dir = tempfile::tempdir().unwrap();
        // `serve` always prints it, even with nothing configured.
        let cfg = resolve_none(None, dir.path()).unwrap();
        assert_eq!(
            cfg.serve_startup_line(Some(Ok(1))),
            "[barca] env default (built-in default); artifact store local (.barca/artifacts); \
             metadata .barca/metadata.db (db format 1)"
        );
        let cfg = resolve_none(Some("prod"), dir.path()).unwrap();
        assert_eq!(
            cfg.serve_startup_line(None),
            "[barca] env prod (--env); artifact store local (.barca/envs/prod/artifacts); \
             metadata .barca/envs/prod/metadata.db (not created yet)"
        );
        assert!(
            cfg.serve_startup_line(Some(Err(())))
                .ends_with("(unusable)")
        );
    }

    #[test]
    fn env_var_overrides_toml_uri() {
        let dir = tempfile::tempdir().unwrap();
        write_toml(dir.path(), "[remote]\nuri = \"s3://toml-bucket/proj\"\n");
        let vars = [("BARCA_REMOTE_URI", "s3://env-bucket/proj")];
        let cfg = resolve_vars(None, dir.path(), &vars).unwrap();
        assert!(cfg.artifact_root.starts_with("s3://env-bucket/proj/"));
        assert!(
            cfg.backup_uri
                .as_deref()
                .is_some_and(|u| u.starts_with("s3://env-bucket/proj/"))
        );
    }

    /// The shared history's settings are refused by name, with the release that removed them,
    /// even under BARCA_REMOTE=off (RFC-0009).
    #[test]
    fn removed_shared_history_settings_are_usage_errors_naming_the_release() {
        let dir = tempfile::tempdir().unwrap();
        for key in [
            "state = \"optimistic\"",
            "state = \"off\"",
            "state_uri = \"s3://b/h.db\"",
            "push_retries = 3",
        ] {
            write_toml(
                dir.path(),
                &format!("[remote]\nuri = \"s3://b/p\"\n{key}\n"),
            );
            let name = key.split(' ').next().unwrap();
            for vars in [&[][..], &[("BARCA_REMOTE", "off")]] {
                let err = resolve_vars(None, dir.path(), vars).unwrap_err();
                assert!(matches!(err, BarcaError::Usage(_)), "{key}");
                let msg = err.to_string();
                assert!(msg.contains(&format!("`[remote] {name}`")), "{msg}");
                assert!(msg.contains(SHARED_HISTORY_REMOVED_IN), "{msg}");
            }
        }
        write_toml(dir.path(), "[remote]\nuri = \"s3://b/p\"\n");
        for var in ["BARCA_STATE", "BARCA_STATE_URI", "BARCA_PUSH_RETRIES"] {
            let msg = resolve_vars(None, dir.path(), &[(var, "off")])
                .unwrap_err()
                .to_string();
            assert!(
                msg.contains(var) && msg.contains(SHARED_HISTORY_REMOVED_IN),
                "{msg}"
            );
        }
    }

    #[test]
    fn local_artifacts_are_not_remote_by_default() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = resolve_none(None, dir.path()).unwrap();
        assert_eq!(cfg.local_artifact_dir, cfg.artifact_root);
        assert!(!cfg.remote_artifacts());
        assert_eq!(cfg.transfer_concurrency, 4);
    }

    #[test]
    fn remote_uri_makes_artifacts_remote_with_env_scoped_local_dir() {
        let dir = tempfile::tempdir().unwrap();
        write_toml(dir.path(), "[remote]\nuri = \"s3://b/p\"\n");
        let cfg = resolve_none(Some("dev"), dir.path()).unwrap();
        assert!(cfg.remote_artifacts());
        assert!(
            cfg.local_artifact_dir
                .ends_with(".barca/envs/dev/artifacts")
        );
    }

    #[test]
    fn plain_path_remote_root_is_remote() {
        // A shared local/NFS directory is a store too — workers still write
        // to .barca/artifacts and the transfer helper copies.
        let dir = tempfile::tempdir().unwrap();
        write_toml(dir.path(), "[remote]\nuri = \"/mnt/shared/proj\"\n");
        let cfg = resolve_none(None, dir.path()).unwrap();
        assert_eq!(cfg.artifact_root, "/mnt/shared/proj/default/artifacts");
        assert!(cfg.remote_artifacts());
    }

    #[test]
    fn artifact_uri_pointing_at_local_dir_is_not_remote() {
        let dir = tempfile::tempdir().unwrap();
        for v in [
            ".barca/artifacts",
            "./.barca/artifacts",
            ".barca/artifacts/",
        ] {
            let cfg = resolve_vars(None, dir.path(), &[("BARCA_ARTIFACT_URI", v)]).unwrap();
            assert!(!cfg.remote_artifacts(), "{v} should be the local store");
        }
    }

    #[test]
    fn artifact_uri_env_makes_artifacts_remote() {
        let dir = tempfile::tempdir().unwrap();
        let vars = [("BARCA_ARTIFACT_URI", "memory://arts")];
        let cfg = resolve_vars(None, dir.path(), &vars).unwrap();
        assert!(cfg.remote_artifacts());
    }

    #[test]
    fn transfer_concurrency_toml_then_env() {
        let dir = tempfile::tempdir().unwrap();
        write_toml(
            dir.path(),
            "[remote]\nuri = \"s3://b/p\"\ntransfer_concurrency = 8\n",
        );
        assert_eq!(
            resolve_none(None, dir.path()).unwrap().transfer_concurrency,
            8
        );
        let vars = [("BARCA_TRANSFER_CONCURRENCY", "16")];
        assert_eq!(
            resolve_vars(None, dir.path(), &vars)
                .unwrap()
                .transfer_concurrency,
            16
        );
    }

    #[test]
    fn transfer_timeout_default_toml_and_env() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            resolve_none(None, dir.path())
                .unwrap()
                .transfer_timeout_secs,
            600
        );
        write_toml(
            dir.path(),
            "[remote]\nuri = \"s3://b/p\"\ntransfer_timeout = 120\n",
        );
        assert_eq!(
            resolve_none(None, dir.path())
                .unwrap()
                .transfer_timeout_secs,
            120
        );
        let vars = [("BARCA_TRANSFER_TIMEOUT", "30")];
        assert_eq!(
            resolve_vars(None, dir.path(), &vars)
                .unwrap()
                .transfer_timeout_secs,
            30
        );
        for bad in ["0", "soon"] {
            assert!(
                resolve_vars(None, dir.path(), &[("BARCA_TRANSFER_TIMEOUT", bad)]).is_err(),
                "{bad} should be rejected"
            );
        }
    }

    #[test]
    fn transfer_concurrency_rejects_zero_and_garbage() {
        let dir = tempfile::tempdir().unwrap();
        for bad in ["0", "lots"] {
            assert!(
                resolve_vars(None, dir.path(), &[("BARCA_TRANSFER_CONCURRENCY", bad)]).is_err(),
                "{bad} should be rejected"
            );
        }
    }

    #[test]
    fn artifact_uri_back_compat_is_literal() {
        let dir = tempfile::tempdir().unwrap();
        let vars = [("BARCA_ARTIFACT_URI", "memory://arts")];
        let cfg = resolve_vars(None, dir.path(), &vars).unwrap();
        assert_eq!(cfg.artifact_root, "memory://arts"); // no env prefix
        assert!(cfg.backup_uri.is_none());
    }

    #[test]
    fn storage_options_merge_env_wins_per_key() {
        let dir = tempfile::tempdir().unwrap();
        write_toml(
            dir.path(),
            r#"
[remote.storage_options.abfs]
account_name = "toml-acct"
anon = false
[remote.storage_options.s3]
region = "us-east-1"
"#,
        );
        let vars = [(
            "BARCA_STORAGE_OPTIONS",
            r#"{"abfs": {"account_name": "env-acct"}}"#,
        )];
        let cfg = resolve_vars(None, dir.path(), &vars).unwrap();
        let merged: serde_json::Value =
            serde_json::from_str(cfg.storage_options_json.as_deref().unwrap()).unwrap();
        assert_eq!(merged["abfs"]["account_name"], "env-acct"); // env wins
        assert_eq!(merged["abfs"]["anon"], false); // toml key preserved
        assert_eq!(merged["s3"]["region"], "us-east-1");
    }

    #[test]
    fn invalid_env_name_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let err = resolve_none(Some("bad/name"), dir.path()).unwrap_err();
        assert!(err.to_string().contains("invalid environment name"));
    }

    #[test]
    fn malformed_toml_is_hard_error() {
        let dir = tempfile::tempdir().unwrap();
        write_toml(dir.path(), "[remote\nuri = 3");
        let err = resolve_none(None, dir.path()).unwrap_err();
        assert!(err.to_string().contains("barca.toml"));
    }

    #[test]
    fn unknown_toml_key_is_hard_error() {
        let dir = tempfile::tempdir().unwrap();
        write_toml(dir.path(), "[remote]\nurii = \"typo\"\n");
        assert!(resolve_none(None, dir.path()).is_err());
    }
}
