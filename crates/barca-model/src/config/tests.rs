/// `[cache] metadata_max_size` and `BARCA_CACHE_METADATA_MAX_SIZE` (#1082): the variable
/// wins, the grammar is `max_size`'s, and a bad value is a usage error naming its source.
#[test]
fn metadata_max_size_is_read_from_the_file_and_the_environment() {
    use crate::cache_size::MaxSize;
    let file = |raw: &str| -> super::CacheToml { toml::from_str(raw).unwrap() };
    let read = |vars, cache: Option<&super::CacheToml>| super::cache_metadata_max_size(vars, cache);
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
    let rebase = |path: &str, cwd: &str| rebase_onto_root(Path::new(path), Path::new(cwd), root);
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
fn deferred_backup_is_opt_in_and_environment_overrides_the_file() {
    let dir = tempfile::tempdir().unwrap();
    assert!(!resolve_none(None, dir.path()).unwrap().defer_backup);
    write_toml(dir.path(), "[remote]\ndefer_backup = true\n");
    assert!(resolve_none(None, dir.path()).unwrap().defer_backup);
    assert!(
        !resolve_vars(None, dir.path(), &[("BARCA_DEFER_BACKUP", "false")])
            .unwrap()
            .defer_backup
    );
    assert!(resolve_vars(None, dir.path(), &[("BARCA_DEFER_BACKUP", "maybe")]).is_err());
    write_toml(dir.path(), "[remote]\ndefer_backup = \"true\"\n");
    assert!(resolve_none(None, dir.path()).is_err());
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
fn process_memory_budget_defaults_to_two_gb_and_accepts_project_and_environment_overrides() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        resolve_none(None, dir.path())
            .unwrap()
            .process_memory_budget,
        Some(2_000_000_000)
    );
    write_toml(
        dir.path(),
        "[execution]\nprocess_memory_budget = '128MiB'\n",
    );
    assert_eq!(
        resolve_none(None, dir.path())
            .unwrap()
            .process_memory_budget,
        Some(128 << 20)
    );
    assert_eq!(
        resolve_vars(None, dir.path(), &[("BARCA_PROCESS_MEMORY_BUDGET", "off")])
            .unwrap()
            .process_memory_budget,
        None
    );
    assert!(resolve_vars(None, dir.path(), &[("BARCA_PROCESS_MEMORY_BUDGET", "50%")]).is_err());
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
fn the_memory_default_is_off_unless_set_and_the_env_var_wins() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(resolve_none(None, dir.path()).unwrap().memory_default, None);
    write_toml(dir.path(), "[execution]\nmemory_default = \"2GB\"\n");
    assert_eq!(
        resolve_none(None, dir.path()).unwrap().memory_default,
        Some((2_000_000_000, "[execution] memory_default"))
    );
    let cfg = resolve_vars(None, dir.path(), &[("BARCA_MEMORY_DEFAULT", "1GiB")]).unwrap();
    assert_eq!(cfg.memory_default, Some((1 << 30, "BARCA_MEMORY_DEFAULT")));
    let cfg = resolve_vars(None, dir.path(), &[("BARCA_MEMORY_DEFAULT", "off")]).unwrap();
    assert_eq!(cfg.memory_default, None);
    for bad in ["50%", "lots", "0"] {
        let err = resolve_vars(None, dir.path(), &[("BARCA_MEMORY_DEFAULT", bad)]).unwrap_err();
        assert!(matches!(err, BarcaError::Usage(_)), "{bad}: {err}");
        assert!(err.to_string().contains("BARCA_MEMORY_DEFAULT"), "{err}");
    }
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

/// `[cache] pack_small` and `BARCA_CACHE_PACK_SMALL` (#1218): on unless one says otherwise, the
/// variable wins, and a value that is not a yes or a no is a usage error naming the variable.
#[test]
fn pack_small_is_on_by_default_and_read_from_the_file_and_the_environment() {
    let file = |raw: &str| -> super::CacheToml { toml::from_str(raw).unwrap() };
    let read = |vars, cache: Option<&super::CacheToml>| super::cache_pack_small(vars, cache);
    assert!(read(super::Vars::NONE, None).unwrap());
    assert!(read(super::Vars::NONE, Some(&file("max_size = \"off\""))).unwrap());
    assert!(read(super::Vars::NONE, Some(&file("pack_small = true"))).unwrap());
    let off = file("pack_small = false");
    assert!(!read(super::Vars::NONE, Some(&off)).unwrap());
    let on = super::Vars::Fixed(&[("BARCA_CACHE_PACK_SMALL", "ON")]);
    assert!(read(on, Some(&off)).unwrap());
    let no = super::Vars::Fixed(&[("BARCA_CACHE_PACK_SMALL", "0")]);
    assert!(!read(no, None).unwrap());
    let bad = super::Vars::Fixed(&[("BARCA_CACHE_PACK_SMALL", "sometimes")]);
    let Err(super::BarcaError::Usage(msg)) = read(bad, None) else {
        panic!("a usage error")
    };
    assert!(
        msg.starts_with("BARCA_CACHE_PACK_SMALL: expected true or false"),
        "{msg}"
    );
}

/// What a client says about sinks to a server (#1389): its flag, then `BARCA_SINKS`, then
/// `sinks` under `[env.<name>]` for the environment the server runs; nothing when none is
/// set (an empty variable is unset). A relative `local:` directory is kept as written.
#[test]
fn a_client_reads_its_own_sinks_setting_for_the_servers_environment() {
    use super::{Vars, client_sinks_with};
    use crate::sinks_mode::{SinksMode, SinksSource};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let below = root.join("sub");
    std::fs::create_dir(&below).unwrap();
    let read = |flag, cli_env, server_env, vars| {
        client_sinks_with(&below, flag, cli_env, server_env, vars).unwrap()
    };
    assert_eq!(read(None, None, None, Vars::NONE), None);
    assert_eq!(
        read(None, None, None, Vars::Fixed(&[("BARCA_SINKS", "")])),
        None
    );

    write_toml(
        root,
        "[env.default]\nsinks = \"off\"\n[env.exp]\nsinks = \"local:./out/x/\"\n[env.prod]\n",
    );
    // The barca.toml above the directory the command was typed in, for the server's env.
    let mine = read(None, None, Some("exp"), Vars::NONE).unwrap();
    assert_eq!(
        mine.mode,
        SinksMode::Local(root.join("out/x").display().to_string())
    );
    assert_eq!(
        (mine.source, mine.env.as_str(), mine.raw.as_str()),
        (SinksSource::Toml, "exp", "local:./out/x/")
    );
    assert_eq!(mine.relative_dir.as_deref(), Some("out/x"));
    assert_eq!(read(None, None, Some("prod"), Vars::NONE), None);
    // Without the server's, the client's own: --env, then BARCA_ENV, then the default.
    let own = |cli_env, vars| read(None, cli_env, None, vars).map(|mine| mine.mode);
    assert_eq!(own(None, Vars::NONE), Some(SinksMode::Off));
    assert_eq!(own(Some("prod"), Vars::NONE), None);
    assert_eq!(own(None, Vars::Fixed(&[("BARCA_ENV", "prod")])), None);
    // The variable before the file, the flag before both.
    let var = Vars::Fixed(&[("BARCA_SINKS", "declared")]);
    let mine = read(None, None, Some("exp"), var).unwrap();
    assert_eq!(
        (mine.mode.clone(), mine.source),
        (SinksMode::Declared, SinksSource::EnvVar)
    );
    let mine = read(Some("local:/abs/out"), None, Some("exp"), var).unwrap();
    assert_eq!(
        (mine.mode, mine.source, mine.relative_dir),
        (SinksMode::Local("/abs/out".into()), SinksSource::Flag, None)
    );
    let Err(super::BarcaError::Usage(msg)) =
        client_sinks_with(&below, Some("sideways"), None, None, Vars::NONE)
    else {
        panic!("a usage error")
    };
    assert!(msg.starts_with("--sinks: unknown value"), "{msg}");
}

/// What a server's settings say about sinks now (#1389), against what it started with.
#[test]
fn a_servers_sinks_setting_is_read_again_from_its_file() {
    use super::{Vars, sinks_now_with};
    use crate::sinks_mode::{SinksMode, SinksSource};
    let dir = tempfile::tempdir().unwrap();
    let now = |vars| sinks_now_with(dir.path(), "default", vars);
    assert_eq!(
        now(Vars::NONE).unwrap(),
        (SinksMode::Declared, SinksSource::BuiltIn)
    );
    write_toml(dir.path(), "[env.default]\nsinks = \"off\"\n");
    assert_eq!(
        now(Vars::NONE).unwrap(),
        (SinksMode::Off, SinksSource::Toml)
    );
    let var = Vars::Fixed(&[("BARCA_SINKS", "declared")]);
    assert_eq!(
        now(var).unwrap(),
        (SinksMode::Declared, SinksSource::EnvVar)
    );
    // A file that cannot be read says nothing: the caller starts no run.
    write_toml(dir.path(), "[env.default]\nsinks = \n");
    assert!(now(Vars::NONE).is_err());
}

#[test]
fn queue_first_is_off_by_default_and_the_headroom_needs_it() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = resolve_none(None, dir.path()).unwrap();
    assert_eq!(
        (cfg.server_queue_first, cfg.server_first_headroom),
        (false, None)
    );
    write_toml(dir.path(), "[server]\nqueue_first = true\n");
    let cfg = resolve_none(None, dir.path()).unwrap();
    assert_eq!(
        (cfg.server_queue_first, cfg.server_first_headroom),
        (true, None)
    );
    write_toml(
        dir.path(),
        "[server]\ncapacity = 1\nqueue_first = true\nfirst_headroom = 2\n",
    );
    let cfg = resolve_none(None, dir.path()).unwrap();
    assert_eq!(
        (cfg.server_queue_first, cfg.server_first_headroom),
        (true, Some(2))
    );
    write_toml(
        dir.path(),
        "[server]\nqueue_first = true\nfirst_headroom = 0\n",
    );
    assert_eq!(
        resolve_none(None, dir.path())
            .unwrap()
            .server_first_headroom,
        Some(0)
    );
    // The headroom is weight for runs queued first: without the setting that lets a run
    // ask, it is a usage error, whatever its value.
    for body in [
        "[server]\ncapacity = 1\nfirst_headroom = 1\n",
        "[server]\ncapacity = 1\nqueue_first = false\nfirst_headroom = 0\n",
    ] {
        write_toml(dir.path(), body);
        let err = resolve_none(None, dir.path()).unwrap_err();
        assert!(matches!(err, BarcaError::Usage(_)), "{err:?}");
        let err = err.to_string();
        assert!(
            err.contains("first_headroom") && err.contains("queue_first = true"),
            "{err}"
        );
    }
    for bad in ["-1", "1.5", "\"1\"", "true"] {
        write_toml(
            dir.path(),
            &format!("[server]\nqueue_first = true\nfirst_headroom = {bad}\n"),
        );
        let err = resolve_none(None, dir.path()).unwrap_err().to_string();
        assert!(
            err.contains("[server] first_headroom: expected a whole number of at least 0"),
            "{err}"
        );
    }
    write_toml(dir.path(), "[server]\nqueue_first = 1\n");
    assert!(resolve_none(None, dir.path()).is_err());
}

#[test]
fn the_nodes_an_evaluation_may_be_given_are_none_by_default() {
    let dir = tempfile::tempdir().unwrap();
    assert!(
        resolve_none(None, dir.path())
            .unwrap()
            .server_given
            .is_empty()
    );
    write_toml(
        dir.path(),
        "[server]\ngiven = [\"raw_form\", \"p.py:applicant\"]\n",
    );
    assert_eq!(
        resolve_none(None, dir.path()).unwrap().server_given,
        ["raw_form", "p.py:applicant"]
    );
    write_toml(dir.path(), "[server]\ngiven = \"raw_form\"\n");
    assert!(resolve_none(None, dir.path()).is_err());
}
