use super::*;

#[test]
fn names_sort_by_age_and_only_backup_names_count() {
    let at = chrono::DateTime::parse_from_rfc3339("2026-10-14T18:02:11.123Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let name = name_at(at, "/a/.barca/metadata.db", "d1");
    assert!(name.starts_with("2026-10-14T18-02-11.123Z-"), "{name}");
    assert!(name.ends_with(".db") && name.len() == 36, "{name}");
    assert!(is_backup_name(&name));
    // The same millisecond from another directory, or another copy, is another name (#487).
    assert_ne!(name, name_at(at, "/b/.barca/metadata.db", "d1"));
    assert_ne!(name, name_at(at, "/a/.barca/metadata.db", "d2"));
    // 0.26.0's to-the-second names still count, and sort among the new ones by time.
    assert!(is_backup_name("2026-10-14T18-02-11Z.db"));
    let mut names = vec![
        "2026-10-14T18-02-10.999Z-00000000.db".to_string(),
        name.clone(),
        "2026-10-14T18-02-11Z.db".to_string(),
        "2026-10-14T18-02-12Z.db".to_string(),
    ];
    names.sort_unstable_by_key(|n| std::cmp::Reverse(order_key(n)));
    assert_eq!(
        names,
        [
            "2026-10-14T18-02-12Z.db",
            name.as_str(),
            "2026-10-14T18-02-11Z.db",
            "2026-10-14T18-02-10.999Z-00000000.db",
        ]
    );
    for other in [
        "metadata.db",
        "2026-10-14T18-02-11Z.json",
        "2026-10-14T18-02-11Z.db.tmp",
        "2026-10-14T18-02-11.123Z-1a2b3c4d.json",
        "2026-10-14T18-02-11.123Z-1A2B3C4D.db",
        "2026-10-14T18-02-11.123Z-1a2b3c.db",
        ".backup-1.tmp",
        "2026-10-14T18:02:11Z.db",
    ] {
        assert!(!is_backup_name(other), "{other}");
    }
}

pub(super) fn cfg(dir: &Path) -> ResolvedConfig {
    // Alone with its database: another test's `gc` walk would close this one's kept
    // connection, folding the log into a file a test here compares byte for byte.
    barca_db::db::isolate_thread();
    let mut cfg =
        barca_model::config::resolve_with(None, dir, barca_model::config::Vars::NONE).unwrap();
    cfg.db_path = dir
        .join(".barca/metadata.db")
        .to_string_lossy()
        .into_owned();
    cfg.backup_uri = Some(
        dir.join("store/default/state/backups")
            .to_string_lossy()
            .into_owned(),
    );
    // A plain-directory store must be there for a backup to go to it.
    std::fs::create_dir_all(dir.join("store")).unwrap();
    cfg
}

/// The real `barca._state` helper from this checkout, through the test's python3.
pub(super) fn python(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../python")
        .canonicalize()
        .unwrap();
    let path = dir.join("python");
    std::fs::write(
        &path,
        format!(
            "#!/bin/sh\nexport PYTHONPATH='{}'\nexec python3 \"$@\"\n",
            source.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

pub(super) async fn with_runs(cfg: &ResolvedConfig, n: usize) {
    std::fs::create_dir_all(Path::new(&cfg.db_path).parent().unwrap()).unwrap();
    barca_db::db::init_db(&cfg.db_path).await.unwrap();
    for i in 0..n {
        let id = format!("r{i}-{}", barca_db::db::generate_run_id());
        barca_db::db::create_run(&cfg.db_path, &id, "get", "[]", None, Some(1))
            .await
            .unwrap();
        barca_db::db::finish_run(&cfg.db_path, &id, "success", 0, 0, 0.1)
            .await
            .unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn routine_admission_precedes_copy_and_failed_uploads_consume_the_interval() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = cfg(dir.path());
    let python = python(dir.path());
    cfg.backup_interval =
        barca_model::config::BackupInterval(Some(std::time::Duration::from_secs(3600)));
    with_runs(&cfg, 1).await;
    // A missing local store is a real upload failure, with an unsent local copy.
    cfg.backup_uri = Some(
        dir.path()
            .join("missing/default/state/backups")
            .to_string_lossy()
            .into_owned(),
    );
    let first = take_requested(
        &python,
        &cfg,
        Some("first"),
        Request::Routine,
        Until::done(),
    )
    .await
    .unwrap();
    assert!(!first.skipped && first.name.is_some());
    assert!(matches!(first.upload, Some(Err(_))));
    // A copy attempt would fail on these invalid DB bytes. Not-due admission must
    // return without even opening/hashing them, and cannot claim unchanged coverage.
    std::fs::write(&cfg.db_path, b"not a database").unwrap();
    let skipped = take_requested(
        &python,
        &cfg,
        Some("later"),
        Request::Routine,
        Until::done(),
    )
    .await
    .unwrap();
    assert!(skipped.skipped && skipped.name.is_none() && skipped.upload.is_none());
    assert!(take(&python, &cfg, None, Until::done()).await.is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn a_backup_is_written_both_places_and_skipped_when_nothing_changed() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    with_runs(&cfg, 2).await;
    let taken = take(&python, &cfg, Some("r-1"), Until::done())
        .await
        .unwrap();
    let name = taken.name.clone().expect("a copy");
    assert!(matches!(taken.upload, Some(Ok(_))), "{taken:?}");
    let local = cfg.local_backup_dir();
    let store = PathBuf::from(cfg.backup_uri.as_ref().unwrap());
    assert!(local.join(&name).is_file() && store.join(&name).is_file());
    assert!(!unsent_path(&local, &name).exists());
    let sidecar: Sidecar = serde_json::from_slice(
        &std::fs::read(store.join(sidecar_path(Path::new(""), &name))).unwrap(),
    )
    .unwrap();
    assert_eq!(sidecar.run_id.as_deref(), Some("r-1"));
    assert_eq!(sidecar.rows, 2);
    assert_eq!(sidecar.db_format, barca_db::db::schema::ddl::VERSION);
    assert_eq!(
        sidecar.digest,
        checksum::pages(&local.join(&name), Until::done()).unwrap()
    );
    // Nothing changed: nothing is written or uploaded.
    let again = take(&python, &cfg, None, Until::done()).await.unwrap();
    assert_eq!(
        again,
        Taken {
            skipped: false,
            name: None,
            size_bytes: 0,
            upload: None,
            sent: None
        }
    );
    assert_eq!(local_names(&local), vec![name]);
}

/// A backup killed at its copy left the directory the copy was staged in, as large as the
/// database, and nothing ever removed it. Marked staging directories are cleaned by the
/// database module; the next backup removes its named staging files, preserving unrelated
/// temporary files and legacy unmarked directories.
#[cfg(unix)]
#[tokio::test]
async fn the_next_backup_removes_what_a_killed_one_left_staged() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    with_runs(&cfg, 1).await;
    let first = take(&python, &cfg, None, Until::done()).await.unwrap();
    let local = cfg.local_backup_dir();
    std::fs::create_dir(local.join(".tmpAb12Cd")).unwrap();
    std::fs::write(local.join(".tmpAb12Cd").join(".tmpXyZ"), b"a staged copy").unwrap();
    let left = [
        ".backup-123.tmp",
        ".backup-123.tmp-wal",
        ".backup-123.pages.tmp",
        ".backup-123.pages-json.tmp",
        ".2026-10-14T18-02-11.123Z-1a2b3c4d.json.tmp",
    ];
    for name in left {
        std::fs::write(local.join(name), b"left").unwrap();
    }
    let unrelated = [
        "notes.txt",
        ".notes.tmp",
        ".backup-personal.pages.tmp",
        ".unknown.tmp-wal",
    ];
    for name in unrelated {
        std::fs::write(local.join(name), b"not barca's").unwrap();
    }
    barca_db::db::create_run(&cfg.db_path, "next", "get", "[]", None, Some(1))
        .await
        .unwrap();
    let second = take(&python, &cfg, None, Until::done()).await.unwrap();
    assert!(matches!(second.upload, Some(Ok(_))), "{second:?}");
    assert!(local.join(".tmpAb12Cd").join(".tmpXyZ").exists());
    for name in left {
        assert!(!local.join(name).exists(), "{name} is still there");
    }
    for kept in [".admission.lock", ".last-attempt"]
        .into_iter()
        .chain(unrelated)
    {
        assert!(local.join(kept).exists(), "{kept} was removed");
    }
    assert_eq!(
        local_names(&local),
        vec![second.name.unwrap(), first.name.unwrap()]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn five_copies_are_kept_in_each_place() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    with_runs(&cfg, 1).await;
    let local = cfg.local_backup_dir();
    let store = PathBuf::from(cfg.backup_uri.as_ref().unwrap());
    // Seven older copies in each place, named for seven earlier seconds.
    std::fs::create_dir_all(&local).unwrap();
    std::fs::create_dir_all(&store).unwrap();
    for i in 0..7 {
        let name = format!("2020-01-01T00-00-0{i}Z.db");
        for d in [&local, &store] {
            std::fs::write(d.join(&name), b"old").unwrap();
            std::fs::write(sidecar_path(d, &name), b"{}").unwrap();
        }
    }
    std::fs::write(store.join("metadata.db"), b"not a backup").unwrap();
    let taken = take(&python, &cfg, None, Until::done()).await.unwrap();
    assert!(matches!(taken.upload, Some(Ok(_))), "{taken:?}");
    for d in [&local, &store] {
        let names = local_names(d);
        assert_eq!(names.len(), BACKUPS_KEPT, "{}", d.display());
        assert_eq!(names[0], taken.name.clone().unwrap());
        assert_eq!(names[4], "2020-01-01T00-00-03Z.db");
        assert!(!sidecar_path(d, "2020-01-01T00-00-02Z.db").exists());
    }
    assert!(
        store.join("metadata.db").exists(),
        "only backups are pruned"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn two_directories_backing_up_to_one_store_in_the_same_second_keep_both() {
    // #487: two project directories share one store location and back up at once.
    let root = tempfile::tempdir().unwrap();
    let store = root.path().join("store/default/state/backups");
    let python = python(root.path());
    let mut cfgs = Vec::new();
    for project in ["a", "b"] {
        let dir = root.path().join(project);
        std::fs::create_dir_all(&dir).unwrap();
        let mut cfg = cfg(&dir);
        cfg.backup_uri = Some(store.to_string_lossy().into_owned());
        with_runs(&cfg, 1).await;
        cfgs.push(cfg);
    }
    std::fs::create_dir_all(root.path().join("store")).unwrap();
    // At once: the two names fall in the same second (and usually the same millisecond).
    let (a, b) = tokio::join!(
        take(&python, &cfgs[0], Some("run-a"), Until::done()),
        take(&python, &cfgs[1], Some("run-b"), Until::done()),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(matches!(a.upload, Some(Ok(_))), "{a:?}");
    assert!(matches!(b.upload, Some(Ok(_))), "{b:?}");
    let (a, b) = (a.name.unwrap(), b.name.unwrap());
    assert_ne!(a, b);
    // Both are in the store, each with its own sidecar, and both directories list both.
    let mut stored = local_names(&store);
    stored.sort();
    let mut want = vec![a.clone(), b.clone()];
    want.sort();
    assert_eq!(stored, want);
    for (name, run) in [(&a, "run-a"), (&b, "run-b")] {
        let side = read_sidecar(&sidecar_path(&store, name)).unwrap();
        assert_eq!(side.run_id.as_deref(), Some(run));
    }
    let listed = list(&python, &cfgs[1]).await.unwrap();
    let names: Vec<&str> = listed.backups.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(names.contains(&a.as_str()) && names.contains(&b.as_str()));
}

#[cfg(unix)]
#[tokio::test]
async fn two_projects_on_one_store_name_their_backups_and_restore_prefers_its_own() {
    // #553: each sidecar names the host and project directory that took it; a listing
    // marks this one's, finds the other's newer one, and restore without --from takes
    // this one's newest.
    let root = tempfile::tempdir().unwrap();
    let root_path = std::fs::canonicalize(root.path()).unwrap();
    let store = root_path.join("store/default/state/backups");
    let python = python(&root_path);
    let mut cfgs = Vec::new();
    for project in ["a", "b"] {
        let dir = root_path.join(project);
        std::fs::create_dir_all(&dir).unwrap();
        let mut cfg = cfg(&dir);
        cfg.backup_uri = Some(store.to_string_lossy().into_owned());
        with_runs(&cfg, 1).await;
        cfgs.push(cfg);
    }
    std::fs::create_dir_all(root_path.join("store")).unwrap();
    let (a, b) = (&cfgs[0], &cfgs[1]);
    let first_a = take(&python, a, Some("a1"), Until::done())
        .await
        .unwrap()
        .name
        .unwrap();
    let side = read_sidecar(&sidecar_path(&store, &first_a)).unwrap();
    assert_eq!(
        side.host.as_deref(),
        Some(barca_model::process::local_host().as_str())
    );
    assert_eq!(
        side.project.as_deref(),
        Some(root_path.join("a").to_str().unwrap())
    );
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    with_runs(b, 1).await;
    let from_b = take(&python, b, Some("b1"), Until::done())
        .await
        .unwrap()
        .name
        .unwrap();
    let listed = list(&python, a).await.unwrap();
    let by_name = |n: &str| listed.backups.iter().find(|e| e.name == n).unwrap();
    assert_eq!(by_name(&first_a).mine, Some(true));
    assert_eq!(by_name(&from_b).mine, Some(false));
    assert_eq!(
        by_name(&from_b).project.as_deref(),
        Some(root_path.join("b").to_str().unwrap())
    );
    assert_eq!(
        interleaved(&listed.backups).map(|e| e.name.as_str()),
        Some(from_b.as_str())
    );
    // B has a backup of its own now, but A's is older than it: nothing interleaved for B.
    assert!(interleaved(&list(&python, b).await.unwrap().backups).is_none());
    let restored = restore(&python, a, None).await.unwrap();
    assert_eq!(restored.restored, first_a);
    assert_eq!(restored.run_id.as_deref(), Some("a1"));
    assert_eq!(
        restored.project.as_deref(),
        Some(root_path.join("a").to_str().unwrap())
    );
    // --from 1 is still the newest, whoever took it.
    let restored = restore(&python, a, Some("1")).await.unwrap();
    assert_eq!(restored.restored, from_b);
}

#[test]
fn a_sidecar_from_before_hosts_were_recorded_still_reads() {
    let old: Sidecar = serde_json::from_str(
        r#"{"run_id":"r1","rows":2,"digest":"d","barca_version":"0.28.3","db_format":3}"#,
    )
    .unwrap();
    assert_eq!((old.host, old.project), (None, None));
    let here = Writer::of("/p/.barca/envs/dev/metadata.db");
    assert_eq!(here.project, "/p");
    assert_eq!(here.is(None, None), None);
    assert_eq!(here.is(Some(&here.host.clone()), Some("/p")), Some(true));
    assert_eq!(here.is(Some(&here.host.clone()), Some("/q")), Some(false));
    assert_eq!(here.is(Some("elsewhere"), Some("/p")), Some(false));
    assert_eq!(here.describe("elsewhere", Some("/p")), "elsewhere");
    assert_eq!(
        here.describe(&here.host.clone(), Some("/q")),
        format!("{}:/q", here.host)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_failed_upload_keeps_the_local_copy_and_the_next_backup_sends_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = cfg(dir.path());
    let python = python(dir.path());
    with_runs(&cfg, 1).await;
    // A store that is a file where its directory belongs cannot take the upload.
    let blocked = dir.path().join("blocked");
    std::fs::write(&blocked, b"").unwrap();
    let good = cfg
        .backup_uri
        .replace(blocked.join("backups").to_string_lossy().into_owned());
    let taken = take(&python, &cfg, None, Until::done()).await.unwrap();
    let name = taken.name.clone().unwrap();
    assert!(matches!(taken.upload, Some(Err(_))), "{taken:?}");
    assert!(unsent_path(&cfg.local_backup_dir(), &name).exists());
    // Nothing changed since, but the copy is still waiting for the store.
    cfg.backup_uri = good;
    let retried = take(&python, &cfg, None, Until::done()).await.unwrap();
    assert_eq!(retried.name, None);
    assert!(matches!(retried.upload, Some(Ok(_))), "{retried:?}");
    assert!(
        PathBuf::from(cfg.backup_uri.as_ref().unwrap())
            .join(&name)
            .is_file()
    );
    assert!(!unsent_path(&cfg.local_backup_dir(), &name).exists());
}

#[tokio::test]
async fn a_backup_waiting_for_the_lock_stops_at_its_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    with_runs(&cfg, 1).await;
    let lock = std::fs::File::options()
        .write(true)
        .open(format!("{}.lock", cfg.db_path))
        .unwrap();
    lock.lock().unwrap();
    let result = take(
        Path::new("must-not-start"),
        &cfg,
        None,
        Until {
            cancel: None,
            deadline: Some(std::time::Instant::now() + std::time::Duration::from_millis(100)),
        },
    )
    .await;
    assert!(matches!(result, Err(BarcaError::Cancelled)));
    assert!(local_names(&cfg.local_backup_dir()).is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn versioned_roots_verify_local_and_store_whole_copies_before_restore() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    with_runs(&cfg, 1).await;
    let name = take(&python, &cfg, None, Until::done())
        .await
        .unwrap()
        .name
        .unwrap();
    let local = cfg.local_backup_dir();
    let store = PathBuf::from(cfg.backup_uri.as_ref().unwrap());
    let root = checksum::pages(&local.join(&name), Until::done()).unwrap();
    for place in [&local, &store] {
        let mut side = read_sidecar(&sidecar_path(place, &name)).unwrap();
        side.digest = root.clone();
        std::fs::write(
            sidecar_path(place, &name),
            serde_json::to_vec(&side).unwrap(),
        )
        .unwrap();
    }
    assert_eq!(restore(&python, &cfg, None).await.unwrap().from, "local");
    // The file is still valid SQLite, but its root no longer matches the sidecar.
    let db = libsql::Builder::new_local(local.join(&name))
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute("UPDATE runs SET target='changed'", ())
        .await
        .unwrap();
    drop(conn);
    drop(db);
    assert_eq!(restore(&python, &cfg, None).await.unwrap().from, "store");
    std::fs::copy(local.join(&name), store.join(&name)).unwrap();
    let before = std::fs::read(&cfg.db_path).unwrap();
    assert!(
        matches!(restore(&python, &cfg, None).await, Err(BarcaError::Usage(msg)) if msg.contains("digest"))
    );
    assert_eq!(std::fs::read(&cfg.db_path).unwrap(), before);
    // A future/unknown tagged algorithm must never silently bypass verification.
    for place in [&local, &store] {
        let mut side = read_sidecar(&sidecar_path(place, &name)).unwrap();
        side.digest = "sha256-pages-v2:unknown".into();
        std::fs::write(
            sidecar_path(place, &name),
            serde_json::to_vec(&side).unwrap(),
        )
        .unwrap();
    }
    assert!(
        matches!(restore(&python, &cfg, None).await, Err(BarcaError::Usage(msg)) if msg.contains("unsupported"))
    );
}

#[cfg(unix)]
#[tokio::test]
async fn restore_validates_moves_the_current_database_aside_and_refuses_bad_copies() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    // No backup at all: a usage error.
    assert!(matches!(
        restore(&python, &cfg, None).await,
        Err(BarcaError::Usage(_))
    ));
    with_runs(&cfg, 1).await;
    let first = take(&python, &cfg, None, Until::done())
        .await
        .unwrap()
        .name
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    with_runs(&cfg, 2).await;
    let second = take(&python, &cfg, None, Until::done())
        .await
        .unwrap()
        .name
        .unwrap();
    assert_ne!(first, second);
    let listed = list(&python, &cfg).await.unwrap();
    assert_eq!(
        listed
            .backups
            .iter()
            .map(|b| (b.index, b.name.as_str(), b.location.as_str(), b.agree))
            .collect::<Vec<_>>(),
        vec![
            (1, second.as_str(), "both", Some(true)),
            (2, first.as_str(), "both", Some(true))
        ]
    );
    // By index: the older one, with one run.
    let restored = restore(&python, &cfg, Some("2")).await.unwrap();
    assert_eq!(
        (restored.restored.as_str(), restored.from.as_str()),
        (first.as_str(), "local")
    );
    assert_eq!(barca_db::db::count_runs(&cfg.db_path).await.unwrap(), 1);
    let pre = restored.pre_restore.unwrap();
    assert_eq!(barca_db::db::count_runs(&pre).await.unwrap(), 3);
    // By name, from the store when the local copy is gone; the newest is the default.
    std::fs::remove_file(cfg.local_backup_dir().join(&second)).unwrap();
    let restored = restore(&python, &cfg, None).await.unwrap();
    assert_eq!(
        (restored.restored.as_str(), restored.from.as_str()),
        (second.as_str(), "store")
    );
    assert_eq!(barca_db::db::count_runs(&cfg.db_path).await.unwrap(), 3);
    // A damaged copy is refused, naming the next newest; nothing is touched.
    let store = PathBuf::from(cfg.backup_uri.as_ref().unwrap());
    std::fs::write(store.join(&second), b"garbage").unwrap();
    let before = std::fs::read(&cfg.db_path).unwrap();
    let refused = restore(&python, &cfg, Some(second.trim_end_matches(".db"))).await;
    match refused {
        Err(BarcaError::Usage(msg)) => assert!(msg.contains("--from 2"), "{msg}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(std::fs::read(&cfg.db_path).unwrap(), before);
    // An unknown name or index is a usage error.
    for sel in ["9", "nope"] {
        assert!(matches!(
            restore(&python, &cfg, Some(sel)).await,
            Err(BarcaError::Usage(_))
        ));
    }
}

/// About `mb` megabytes of history, so a one-row change is a small share of the database.
async fn with_history(cfg: &ResolvedConfig, mb: usize) {
    with_runs(cfg, 1).await;
    let _g = barca_db::db::db_guard().await;
    let (_db, conn) = barca_db::db::open_conn(&cfg.db_path).await.unwrap();
    for i in 0..mb * 16 {
        conn.execute(
            "INSERT INTO logs (run_id, node_id, seq, line) VALUES ('r', 'n', ?1, \
                 printf('%.65000c', 'x'))",
            [i as i64],
        )
        .await
        .unwrap();
    }
}

fn store_dir(cfg: &ResolvedConfig) -> PathBuf {
    PathBuf::from(cfg.backup_uri.as_ref().unwrap())
}

fn store_sidecar(cfg: &ResolvedConfig, name: &str) -> Sidecar {
    read_sidecar(&sidecar_path(&store_dir(cfg), name)).unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn a_missing_delta_base_requests_a_verified_whole_copy_before_publication() {
    use std::os::unix::fs::FileExt;
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    with_history(&cfg, 4).await;
    let base = take(&python, &cfg, None, Until::done())
        .await
        .unwrap()
        .name
        .unwrap();
    with_runs(&cfg, 1).await;
    let Copy::Unsent(copied) = copy_requested(&cfg, None, Request::Final, Until::done())
        .await
        .unwrap()
    else {
        panic!("new local copy")
    };
    let name = copied.name.clone();
    let store = store_dir(&cfg);
    std::fs::remove_file(store.join(&base)).unwrap();
    // Corrupt an untouched page after its digest was computed. A delta cannot transmit
    // this corruption; the missing remote base must not silently publish it whole either.
    let local = cfg.local_backup_dir().join(&name);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&local)
        .unwrap();
    file.write_all_at(b"corrupt", 1024 * 1024).unwrap();
    drop(file);
    let taken = copied.upload(&python, &cfg, Until::done()).await.unwrap();
    assert!(matches!(taken.upload, Some(Err(why)) if why.contains("digest")));
    assert!(!store.join(&name).exists());
    assert!(!store.join(format!("{}.pages", stem(&name))).exists());
    assert!(!sidecar_path(&store, &name).exists());
}

#[cfg(unix)]
#[tokio::test]
async fn after_a_one_row_change_only_the_changed_pages_are_uploaded_and_restore_rebuilds_the_copy()
{
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    let store = store_dir(&cfg);
    let local = cfg.local_backup_dir();
    with_history(&cfg, 4).await;
    let first = take(&python, &cfg, Some("r1"), Until::done())
        .await
        .unwrap();
    let first_name = first.name.clone().unwrap();
    // No base yet: a whole copy.
    assert_eq!(first.sent.as_ref().unwrap().base, None);
    assert!(store.join(&first_name).is_file());
    assert!(store_sidecar(&cfg, &first_name).delta.is_none());
    let mut names = vec![first_name.clone()];
    for i in 0..3 {
        barca_db::db::create_run(
            &cfg.db_path,
            &format!("one-{i}"),
            "get",
            "[]",
            None,
            Some(1),
        )
        .await
        .unwrap();
        let taken = take(&python, &cfg, Some("r"), Until::done()).await.unwrap();
        let name = taken.name.clone().unwrap();
        let sent = taken.sent.clone().unwrap();
        assert_eq!(sent.base.as_deref(), Some(names.last().unwrap().as_str()));
        // A one-row change is a few pages of a database of megabytes.
        assert!(
            sent.bytes * 50 < taken.size_bytes,
            "{} of {} bytes",
            sent.bytes,
            taken.size_bytes
        );
        let pages = store.join(format!("{}.pages", stem(&name)));
        assert_eq!(std::fs::metadata(&pages).unwrap().len(), sent.bytes);
        assert!(!store.join(&name).exists());
        let side = store_sidecar(&cfg, &name);
        let d = side.delta.clone().unwrap();
        assert_eq!(d.depth, i + 1);
        // The local copy is whole, and its sidecar says how the store holds it.
        assert_eq!(read_sidecar(&sidecar_path(&local, &name)).unwrap(), side);
        assert_eq!(
            side.digest,
            checksum::pages(&local.join(&name), Until::done()).unwrap()
        );
        names.push(name);
    }
    let listed = list(&python, &cfg).await.unwrap();
    let newest = &listed.backups[0];
    assert_eq!(newest.base.as_deref(), Some(names[2].as_str()));
    assert_eq!(newest.agree, Some(true));
    assert_eq!(listed.backups[3].base, None);
    // From the store alone: whole copy plus three deltas, the digest of the local copy.
    let want = barca_model::hash::file_sha256(&local.join(&names[3])).unwrap();
    // Versioned roots also verify the complete store-only chain independently of an index.
    let roots: BTreeMap<_, _> = names
        .iter()
        .map(|name| {
            (
                name.clone(),
                checksum::pages(&local.join(name), Until::done()).unwrap(),
            )
        })
        .collect();
    for name in &names {
        let mut side = store_sidecar(&cfg, name);
        side.digest = roots[name].clone();
        if let Some(delta) = &mut side.delta {
            delta.base_digest = roots[&delta.base].clone();
        }
        std::fs::write(
            sidecar_path(&store, name),
            serde_json::to_vec(&side).unwrap(),
        )
        .unwrap();
    }
    for n in &names {
        std::fs::remove_file(local.join(n)).unwrap();
        std::fs::remove_file(sidecar_path(&local, n)).unwrap();
    }
    let restored = restore(&python, &cfg, None).await.unwrap();
    assert_eq!(
        (restored.restored.as_str(), restored.from.as_str()),
        (names[3].as_str(), "store")
    );
    assert_eq!(barca_db::db::count_runs(&cfg.db_path).await.unwrap(), 4);
    // What restore put in place is the backup, byte for byte, before any migration wrote.
    let staged = dir.path().join("rebuilt.db");
    let found = find(&python, &cfg).await.0;
    stage_chain(&python, &cfg, &found, &names[3], &staged)
        .await
        .unwrap();
    assert_eq!(barca_model::hash::file_sha256(&staged).unwrap(), want);
}

/// #1192: a checkpoint whose upload did not finish leaves a copy the store does not have.
/// The next backup took that copy as its base, found it missing in the store and sent the
/// whole database, so a database too large for one checkpoint's time was sent whole at
/// the end of every run. The base is the newest copy the store confirmed, however many
/// uploads failed since, and that copy outlives the local pruning.
#[cfg(unix)]
#[tokio::test]
async fn after_failed_uploads_the_changed_pages_are_against_the_last_backup_the_store_has() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = cfg(dir.path());
    let python = python(dir.path());
    let store = store_dir(&cfg);
    let local = cfg.local_backup_dir();
    with_history(&cfg, 4).await;
    let first = take(&python, &cfg, Some("r1"), Until::done())
        .await
        .unwrap();
    let confirmed = first.name.clone().unwrap();
    assert_eq!(first.sent.as_ref().unwrap().base, None);
    // More failed uploads than local copies are kept.
    let blocked = dir.path().join("blocked");
    std::fs::write(&blocked, b"").unwrap();
    let good = cfg
        .backup_uri
        .replace(blocked.join("backups").to_string_lossy().into_owned());
    let mut unsent = Vec::new();
    for i in 0..BACKUPS_KEPT + 1 {
        barca_db::db::create_run(&cfg.db_path, &format!("f-{i}"), "get", "[]", None, Some(1))
            .await
            .unwrap();
        let taken = take(&python, &cfg, Some("r"), Until::done()).await.unwrap();
        assert!(matches!(taken.upload, Some(Err(_))), "{taken:?}");
        unsent.push(taken.name.unwrap());
    }
    let kept = local_names(&local);
    assert_eq!(kept.len(), BACKUPS_KEPT + 1, "{kept:?}");
    assert!(kept.contains(&confirmed), "{kept:?}");
    assert!(!kept.contains(&unsent[0]), "{kept:?}");
    assert_eq!(
        confirmed_base(&local, unsent.last().unwrap()).as_deref(),
        Some(confirmed.as_str())
    );
    // The store is back: one more row, and only changed pages go, against the first copy.
    cfg.backup_uri = good;
    barca_db::db::create_run(&cfg.db_path, "last", "get", "[]", None, Some(1))
        .await
        .unwrap();
    let taken = take(&python, &cfg, Some("r"), Until::done()).await.unwrap();
    let name = taken.name.clone().unwrap();
    let sent = taken.sent.clone().unwrap();
    assert_eq!(sent.base.as_deref(), Some(confirmed.as_str()));
    assert!(
        sent.bytes * 20 < taken.size_bytes,
        "{} of {} bytes",
        sent.bytes,
        taken.size_bytes
    );
    assert!(store.join(format!("{}.pages", stem(&name))).is_file());
    assert_eq!(store_sidecar(&cfg, &name).delta.unwrap().depth, 1);
    // The store alone restores it: the whole copy and the one delta, to the local digest.
    let want = barca_model::hash::file_sha256(&local.join(&name)).unwrap();
    std::fs::remove_dir_all(&local).unwrap();
    let restored = restore(&python, &cfg, None).await.unwrap();
    assert_eq!(
        (restored.restored.as_str(), restored.from.as_str()),
        (name.as_str(), "store")
    );
    assert_eq!(
        barca_db::db::count_runs(&cfg.db_path).await.unwrap(),
        BACKUPS_KEPT + 3
    );
    let staged = dir.path().join("rebuilt.db");
    let found = find(&python, &cfg).await.0;
    stage_chain(&python, &cfg, &found, &name, &staged)
        .await
        .unwrap();
    assert_eq!(barca_model::hash::file_sha256(&staged).unwrap(), want);
}

/// The two halves of a backup: the copy is taken and marked unsent, and the upload,
/// later and holding the database's admission, sends it.
#[cfg(unix)]
#[tokio::test]
async fn a_copy_is_unsent_until_its_upload_and_holds_the_admission_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    with_runs(&cfg, 1).await;
    let Copy::Unsent(copied) = copy_requested(&cfg, None, Request::Early, Until::done())
        .await
        .unwrap()
    else {
        panic!("a first backup has a copy to send");
    };
    let name = copied.name.clone();
    let local = cfg.local_backup_dir();
    assert!(local.join(&name).is_file() && unsent_path(&local, &name).exists());
    assert!(!store_dir(&cfg).join(&name).exists());
    // Another optional backup of the database is skipped while this one is under way.
    for request in [Request::Routine, Request::Early] {
        let Copy::Done(other) = copy_requested(&cfg, None, request, Until::done())
            .await
            .unwrap()
        else {
            panic!("admitted beside a backup under way");
        };
        assert!(other.skipped);
    }
    let taken = copied.upload(&python, &cfg, Until::done()).await.unwrap();
    assert!(matches!(taken.upload, Some(Ok(_))), "{taken:?}");
    assert!(store_dir(&cfg).join(&name).is_file());
    assert!(!unsent_path(&local, &name).exists());
    // An early request does not wait for the interval, and finds nothing new.
    let Copy::Done(again) = copy_requested(&cfg, None, Request::Early, Until::done())
        .await
        .unwrap()
    else {
        panic!("nothing changed since the copy the store has");
    };
    assert!(!again.skipped && again.name.is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn a_missing_or_damaged_link_is_refused_and_nothing_changes() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    let store = store_dir(&cfg);
    let local = cfg.local_backup_dir();
    with_history(&cfg, 2).await;
    let mut names = Vec::new();
    for i in 0..3 {
        barca_db::db::create_run(&cfg.db_path, &format!("x{i}"), "get", "[]", None, Some(1))
            .await
            .unwrap();
        names.push(
            take(&python, &cfg, None, Until::done())
                .await
                .unwrap()
                .name
                .unwrap(),
        );
    }
    for n in &names {
        std::fs::remove_file(local.join(n)).unwrap();
        std::fs::remove_file(sidecar_path(&local, n)).unwrap();
    }
    let before = std::fs::read(&cfg.db_path).unwrap();
    // A damaged delta: one byte of a page flipped. (Its last in the chain: a later delta
    // that rewrites the same page would hide damage to an earlier one, and the result
    // would still be the backup.)
    let newest = store.join(format!("{}.pages", stem(&names[2])));
    let good_newest = std::fs::read(&newest).unwrap();
    let mut bad = good_newest.clone();
    let at = bad.len() - 10;
    bad[at] ^= 0xff;
    std::fs::write(&newest, &bad).unwrap();
    match restore(&python, &cfg, Some("1")).await {
        Err(BarcaError::Usage(msg)) => {
            assert!(msg.contains("Nothing was changed"), "{msg}");
            assert!(msg.contains("digest"), "{msg}");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(std::fs::read(&cfg.db_path).unwrap(), before);
    std::fs::write(&newest, &good_newest).unwrap();
    // Truncated, in the middle of the chain.
    let middle = store.join(format!("{}.pages", stem(&names[1])));
    let good = std::fs::read(&middle).unwrap();
    std::fs::write(&middle, &good[..good.len() - 1]).unwrap();
    match restore(&python, &cfg, Some("1")).await {
        Err(BarcaError::Usage(msg)) => assert!(msg.contains("truncated"), "{msg}"),
        other => panic!("{other:?}"),
    }
    std::fs::write(&middle, &good).unwrap();
    // The whole copy at the root gone.
    std::fs::remove_file(store.join(&names[0])).unwrap();
    std::fs::remove_file(sidecar_path(&store, &names[0])).unwrap();
    match restore(&python, &cfg, Some("1")).await {
        Err(BarcaError::Usage(msg)) => {
            assert!(msg.contains(&names[0]), "{msg}");
            assert!(msg.contains("neither the store nor"), "{msg}");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(std::fs::read(&cfg.db_path).unwrap(), before);
    assert!(!Path::new(&format!("{}.pre-restore", cfg.db_path)).exists());
}

#[cfg(unix)]
#[tokio::test]
async fn pruning_keeps_every_base_a_kept_delta_needs_and_the_chain_restarts_whole() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    let store = store_dir(&cfg);
    with_history(&cfg, 1).await;
    let mut taken = Vec::new();
    for i in 0..(delta::FULL_EVERY + 3) {
        barca_db::db::create_run(&cfg.db_path, &format!("p{i}"), "get", "[]", None, Some(1))
            .await
            .unwrap();
        // A checkpoint: the backup a command ends with goes on for twice as long (below).
        taken.push(
            take_requested(&python, &cfg, None, Request::Early, Until::done())
                .await
                .unwrap(),
        );
    }
    let bases: Vec<Option<String>> = taken
        .iter()
        .map(|t| t.sent.as_ref().unwrap().base.clone())
        .collect();
    // One whole copy, FULL_EVERY deltas, then whole again.
    let whole: Vec<usize> = (0..bases.len()).filter(|&i| bases[i].is_none()).collect();
    assert_eq!(whole, vec![0, delta::FULL_EVERY as usize + 1]);
    // In the store: the five newest, and every backup a kept delta needs.
    let listed = list(&python, &cfg).await.unwrap();
    let in_store: Vec<&BackupEntry> = listed
        .backups
        .iter()
        .filter(|b| b.location != "local")
        .collect();
    let names: std::collections::HashSet<&str> = in_store.iter().map(|b| b.name.as_str()).collect();
    for b in &in_store {
        if let Some(base) = &b.base {
            assert!(
                names.contains(base.as_str()),
                "{} lost its base {base}",
                b.name
            );
        }
    }
    // The five newest are the newest whole copy, the delta after it, and the old chain's
    // last three deltas, which need the rest of that chain down to its whole copy.
    assert_eq!(in_store.len(), taken.len());
    // Every kept backup restores from the store alone.
    for b in &in_store {
        let _ = std::fs::remove_file(cfg.local_backup_dir().join(&b.name));
    }
    let restored = restore(&python, &cfg, Some("5")).await.unwrap();
    assert_eq!(restored.from, "store");
    // Once the five newest are past the old chain, all of it goes.
    for i in 0..3 {
        barca_db::db::create_run(&cfg.db_path, &format!("q{i}"), "get", "[]", None, Some(1))
            .await
            .unwrap();
        take(&python, &cfg, None, Until::done()).await.unwrap();
    }
    let listed = list(&python, &cfg).await.unwrap();
    let left: Vec<&BackupEntry> = listed
        .backups
        .iter()
        .filter(|b| b.location != "local")
        .collect();
    assert_eq!(left.len(), BACKUPS_KEPT, "{left:?}");
    let root = taken[delta::FULL_EVERY as usize + 1].name.clone().unwrap();
    assert_eq!(left.last().unwrap().name, root);
    assert!(store.join(&root).is_file());
}

/// #1272: the backup a command ends with is the one the command waits for, so it sends
/// changed pages where a checkpoint would start a new chain with a whole copy: past
/// [`delta::FULL_EVERY`] deltas, up to twice as many. The chain still restores.
#[cfg(unix)]
#[tokio::test]
async fn the_last_backup_of_a_command_extends_a_chain_a_checkpoint_would_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    with_history(&cfg, 1).await;
    let mut whole = Vec::new();
    let last = 2 * delta::FULL_EVERY as usize + 2;
    for i in 0..last {
        barca_db::db::create_run(&cfg.db_path, &format!("f{i}"), "get", "[]", None, Some(1))
            .await
            .unwrap();
        let taken = take(&python, &cfg, None, Until::done()).await.unwrap();
        if taken.sent.as_ref().unwrap().base.is_none() {
            whole.push(i);
        }
        // A checkpoint taken on the long chain is whole: it starts the next one.
        if i == delta::FULL_EVERY as usize + 5 {
            barca_db::db::create_run(&cfg.db_path, "c", "get", "[]", None, Some(1))
                .await
                .unwrap();
            let checkpoint = take_requested(&python, &cfg, None, Request::Early, Until::done())
                .await
                .unwrap();
            assert_eq!(checkpoint.sent.unwrap().base, None);
            break;
        }
    }
    assert_eq!(whole, vec![0]);
    // The end of the long chain, rebuilt from the store alone.
    let listed = list(&python, &cfg).await.unwrap();
    let chained = &listed.backups[1];
    assert!(chained.base.is_some());
    for b in &listed.backups {
        let _ = std::fs::remove_file(cfg.local_backup_dir().join(&b.name));
    }
    let restored = restore(&python, &cfg, Some("2")).await.unwrap();
    assert_eq!(
        (restored.from.as_str(), &restored.restored),
        ("store", &chained.name)
    );
    // Without a checkpoint the chain ends at twice the length.
    let dir = tempfile::tempdir().unwrap();
    let cfg = self::cfg(dir.path());
    with_history(&cfg, 1).await;
    let mut whole = Vec::new();
    for i in 0..last {
        barca_db::db::create_run(&cfg.db_path, &format!("g{i}"), "get", "[]", None, Some(1))
            .await
            .unwrap();
        let taken = take(&python, &cfg, None, Until::done()).await.unwrap();
        if taken.sent.as_ref().unwrap().base.is_none() {
            whole.push(i);
        }
    }
    assert_eq!(whole, vec![0, 2 * delta::FULL_EVERY as usize + 1]);
}

#[cfg(unix)]
#[tokio::test]
async fn a_whole_copy_an_older_barca_wrote_still_lists_and_restores() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    let store = store_dir(&cfg);
    with_runs(&cfg, 2).await;
    // What 0.51 wrote: a whole copy and a sidecar with no `delta`, in the store only.
    std::fs::create_dir_all(&store).unwrap();
    let name = "2026-10-14T18-02-11.482Z-3f9a1c2e.db";
    {
        let _lock = barca_db::db::lock_db(&cfg.db_path).await.unwrap();
        barca_db::db::fold_log(&cfg.db_path).await.unwrap();
    }
    std::fs::copy(&cfg.db_path, store.join(name)).unwrap();
    let digest = barca_model::hash::file_sha256(&store.join(name)).unwrap();
    std::fs::write(
            sidecar_path(&store, name),
            format!(
                r#"{{"run_id": null, "rows": 4, "digest": "{digest}", "barca_version": "0.51.1", "db_format": 1, "host": "elsewhere", "project": "/p"}}"#
            ),
        )
        .unwrap();
    let listed = list(&python, &cfg).await.unwrap();
    assert_eq!(listed.backups.len(), 1);
    assert_eq!(listed.backups[0].base, None);
    assert_eq!(listed.backups[0].location, "store");
    with_runs(&cfg, 1).await;
    let restored = restore(&python, &cfg, None).await.unwrap();
    assert_eq!(
        (restored.restored.as_str(), restored.from.as_str()),
        (name, "store")
    );
    assert_eq!(barca_db::db::count_runs(&cfg.db_path).await.unwrap(), 2);
    // A backup after it uses it as a base only when this machine has the local copy: here
    // it has none, so the next backup is whole.
    with_runs(&cfg, 1).await;
    let next = take(&python, &cfg, None, Until::done()).await.unwrap();
    assert_eq!(next.sent.unwrap().base, None);
}

#[cfg(unix)]
#[tokio::test]
async fn reset_moves_the_database_aside_starts_empty_and_the_moved_file_restores() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let python = python(dir.path());
    with_runs(&cfg, 2).await;
    // A run in progress in a live process (this one) is handed to `admit`, which refuses.
    let live = barca_db::db::generate_run_id();
    barca_db::db::create_run(&cfg.db_path, &live, "get", "[]", None, Some(1))
        .await
        .unwrap();
    // The log folded in first, as it is when a command ends: the main file is then the
    // whole database, and a refused reset must leave its every byte.
    barca_db::db::close_connections();
    let before = std::fs::read(&cfg.db_path).unwrap();
    let refused = reset(&cfg, |running| {
        assert_eq!(running, std::slice::from_ref(&live));
        Err(BarcaError::Other("in flight".into()))
    })
    .await;
    assert!(matches!(refused, Err(BarcaError::Other(_))));
    assert_eq!(
        std::fs::read(&cfg.db_path).unwrap(),
        before,
        "refused: untouched"
    );
    barca_db::db::finish_run(&cfg.db_path, &live, "success", 0, 0, 0.1)
        .await
        .unwrap();

    let done = reset(&cfg, |running| {
        assert!(running.is_empty(), "{running:?}");
        Ok::<_, BarcaError>(())
    })
    .await
    .unwrap();
    let moved = done.moved_to.clone().unwrap();
    let name = Path::new(&moved).file_name().unwrap().to_string_lossy();
    assert!(name.starts_with("metadata.db.reset-"), "{name}");
    assert_eq!(Path::new(&moved).parent(), Path::new(&cfg.db_path).parent());
    assert_eq!(done.moved[0], moved);
    assert_eq!(done.database, cfg.db_path);
    assert_eq!(
        done.undo.as_deref(),
        Some(format!("barca state restore --from {moved}").as_str())
    );
    assert_eq!(barca_db::db::count_runs(&cfg.db_path).await.unwrap(), 0);
    assert_eq!(barca_db::db::count_runs(&moved).await.unwrap(), 3);

    // The moved file restores, by its path.
    let restored = restore(&python, &cfg, Some(&moved)).await.unwrap();
    assert_eq!(restored.from, "file");
    assert_eq!(barca_db::db::count_runs(&cfg.db_path).await.unwrap(), 3);
    assert!(Path::new(&moved).exists(), "restore copies; the file stays");
    // A file that is not a database is a usage error, and nothing changes.
    let junk = dir.path().join("junk.db");
    std::fs::write(&junk, b"not a database").unwrap();
    assert!(matches!(
        restore(&python, &cfg, Some(&junk.to_string_lossy())).await,
        Err(BarcaError::Usage(_))
    ));
    assert_eq!(barca_db::db::count_runs(&cfg.db_path).await.unwrap(), 3);
}

#[tokio::test]
async fn reset_moves_a_database_that_cannot_be_opened_as_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    // No database yet: an empty one is created, nothing is moved.
    let none = reset(&cfg, |_| Ok::<_, BarcaError>(())).await.unwrap();
    assert_eq!((none.moved_to, none.undo), (None, None));
    assert!(none.moved.is_empty());
    std::fs::write(&cfg.db_path, b"garbage, not SQLite").unwrap();
    std::fs::write(format!("{}-wal", cfg.db_path), b"a log").unwrap();
    let done = reset(&cfg, |_| Ok::<_, BarcaError>(())).await.unwrap();
    let moved = done.moved_to.unwrap();
    assert_eq!(done.moved, vec![moved.clone(), format!("{moved}-wal")]);
    assert_eq!(std::fs::read(&moved).unwrap(), b"garbage, not SQLite");
    assert_eq!(std::fs::read(format!("{moved}-wal")).unwrap(), b"a log");
    assert_eq!(barca_db::db::count_runs(&cfg.db_path).await.unwrap(), 0);
}

#[cfg(unix)]
#[test]
fn a_lock_file_that_cannot_be_opened_is_not_a_held_lock() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    let path = ServeLock::path(&cfg);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::File::open(&path).is_ok() {
        return; // root reads any file
    }
    assert!(matches!(
        ServeLock::acquire(&cfg, "http://127.0.0.1:8274"),
        Err(NotLocked::Unavailable(_))
    ));
    assert_eq!(ServeLock::holder(&cfg), None);
}

#[test]
fn restore_is_refused_while_a_server_holds_the_environment() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg(dir.path());
    assert_eq!(ServeLock::holder(&cfg), None);
    let held = ServeLock::acquire(&cfg, "http://127.0.0.1:8274").unwrap();
    let holder = ServeLock::holder(&cfg).unwrap();
    assert!(holder.contains("http://127.0.0.1:8274"), "{holder}");
    // A second server is told who holds it, which is not the same as a lock nobody can take.
    match ServeLock::acquire(&cfg, "http://127.0.0.1:9000") {
        Err(NotLocked::Held(named)) => assert_eq!(named, holder),
        other => panic!("expected the holder, got {:?}", other.map(|_| "the lock")),
    }
    assert_eq!(ServeLock::holder(&cfg).unwrap(), holder);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let refused = rt.block_on(restore(Path::new("unused"), &cfg, None));
    assert!(matches!(refused, Err(BarcaError::Other(ref m)) if m.contains("barca serve")));
    drop(held);
    // The lock goes with the last descriptor of its open file. A child that another test
    // thread is starting at this instant holds a copy until its exec closes it, so the
    // release is waited for, with a bound, not assumed to be immediate (#524).
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while ServeLock::holder(&cfg).is_some() {
        assert!(
            std::time::Instant::now() < deadline,
            "still held 10s after the server's lock was dropped"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}
