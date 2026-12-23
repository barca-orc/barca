//! The pack pass on a real `.barca/`: what is packed, that every row still reads, what a pass
//! leaves alone beside a run, eviction of packed results, and the recount.

use super::*;
use crate::gc::packs as pass;
use barca_model::packs as model;

/// A keyed result where a worker writes it (`<asset>/<hh>/<hash><ext>`), with its row.
async fn keyed(f: &Fixture, node: &str, hash: &str, body: &[u8], created: &str) -> String {
    keyed_as(f, node, hash, body, created, "json", ".json").await
}

async fn keyed_as(
    f: &Fixture,
    node: &str,
    hash: &str,
    body: &[u8],
    created: &str,
    format: &str,
    ext: &str,
) -> String {
    let asset = node.split('[').next().unwrap().replace(':', "--");
    let rel = format!(".barca/artifacts/{asset}/{}/{hash}{ext}", &hash[..2]);
    let path = f.root().join(&rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, body).unwrap();
    let _g = barca_db::db::db_guard().await;
    let (_h, conn) = barca_db::db::open_conn(&f.db).await.unwrap();
    conn.execute(
        "INSERT INTO materializations (node_id, run_hash, artifact_path, artifact_format, \
         artifact_size_bytes, status, created_at, output_hash) \
         VALUES (?1, ?2, ?3, ?4, ?5, 'success', ?6, ?7)",
        libsql::params![
            node,
            hash,
            rel.as_str(),
            format,
            body.len() as i64,
            created,
            barca_model::hash::sha256_hex(body)
        ],
    )
    .await
    .unwrap();
    rel
}

/// The fixture's environment as the check after a command builds it: from the configuration,
/// not from what is on disk.
fn own_env(f: &Fixture) -> EnvDb {
    EnvDb {
        env: barca_model::config::DEFAULT_ENV.to_string(),
        db_path: f.db.clone(),
        layout: None,
        packing: Packing::Rows,
    }
}

/// (node id, recorded path, evicted) of every successful row, in id order.
async fn recorded(f: &Fixture) -> Vec<(String, String, bool)> {
    let _g = barca_db::db::db_guard().await;
    let (_h, conn) = barca_db::db::open_conn(&f.db).await.unwrap();
    let mut rows = conn
        .query(
            "SELECT node_id, artifact_path, evicted_at IS NOT NULL FROM materializations \
             WHERE status = 'success' ORDER BY id",
            (),
        )
        .await
        .unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        out.push((
            row.get::<String>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            row.get::<i64>(2).unwrap() != 0,
        ));
    }
    out
}

/// The bytes at a recorded path of the fixture, loose or packed.
fn bytes_at(f: &Fixture, recorded: &str) -> std::io::Result<Vec<u8>> {
    model::read(&f.root().join(recorded).display().to_string())
}

fn body(i: usize) -> Vec<u8> {
    format!("{{\"k\": {i}, \"v\": {}}}", i * 2).into_bytes()
}

fn pack_files(f: &Fixture, asset: &str) -> Vec<PathBuf> {
    let dir = f.root().join(".barca/artifacts").join(asset).join("packs");
    let mut out: Vec<PathBuf> = std::fs::read_dir(dir)
        .map(|d| d.flatten().map(|e| e.path()).collect())
        .unwrap_or_default();
    out.sort();
    out
}

const OLD: &str = "2026-10-01 00:00:00";

fn hash(i: usize) -> String {
    barca_model::hash::sha256_hex(format!("run-{i}").as_bytes())
}

#[tokio::test]
async fn gc_packs_small_keyed_results_and_every_row_still_reads() {
    let f = Fixture::new().await;
    let mut loose = Vec::new();
    for i in 0..30 {
        loose.push(keyed(&f, &format!("p.py:a[k={i}]"), &hash(i), &body(i), OLD).await);
    }
    let h = hash(100);
    let pickled = keyed_as(
        &f,
        "p.py:a[k=p]",
        &h,
        b"\x80\x04K\x01.",
        OLD,
        "pickle",
        ".pkl",
    )
    .await;
    // What a pass leaves as files: a large result, a result that is not one key of a
    // partitioned asset, a parquet one, one whose file is not what its row records, and one
    // whose row is marked evicted.
    let large = keyed(&f, "p.py:a[k=large]", &hash(101), &vec![b'1'; 20_000], OLD).await;
    let whole = keyed(&f, "p.py:whole", &hash(102), b"[1]", OLD).await;
    let table = keyed_as(
        &f,
        "p.py:a[k=t]",
        &hash(103),
        b"PAR1",
        OLD,
        "parquet",
        ".parquet",
    )
    .await;
    let changed = keyed(&f, "p.py:a[k=changed]", &hash(104), b"[1, 2]", OLD).await;
    std::fs::write(f.root().join(&changed), b"[9, 9]").unwrap();
    let evicted = keyed(&f, "p.py:a[k=evicted]", &hash(105), b"[3]", OLD).await;
    f.sql(&format!(
        "UPDATE materializations SET evicted_at = datetime('now') WHERE artifact_path = '{evicted}'"
    ))
    .await;

    let predicted = f.gc(MaxSize::Off, true).await;
    assert!(
        predicted.packs.packed_results >= 31,
        "{:?}",
        predicted.packs
    );
    assert!(
        loose.iter().all(|rel| f.exists(rel)),
        "a dry run packs nothing"
    );

    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 31, "{:?}", result.packs);
    assert_eq!(result.packs.packs_written, 1);
    assert_eq!(result.packs.skipped, None);
    assert_eq!(result.evicted_files, 0);
    for rel in loose.iter().chain([&pickled]) {
        assert!(!f.exists(rel), "{rel} was packed and its file removed");
    }
    for rel in [&large, &whole, &table, &changed, &evicted] {
        assert!(f.exists(rel), "{rel} stays a file");
    }
    let rows = recorded(&f).await;
    for (i, (node, path, _)) in rows.iter().take(30).enumerate() {
        assert!(model::is_packed(path), "{node}: {path}");
        assert!(path.ends_with(".json"), "{path}");
        assert_eq!(bytes_at(&f, path).unwrap(), body(i), "{node}");
    }
    let (_, path, _) = &rows[30];
    assert!(path.ends_with(".pkl") && model::is_packed(path), "{path}");
    assert_eq!(bytes_at(&f, path).unwrap(), b"\x80\x04K\x01.");
    for (_, path, _) in &rows[31..] {
        assert!(!model::is_packed(path), "{path}");
    }
    // The pack describes itself, and nothing but it is in `packs/`.
    let packs = pack_files(&f, "p.py--a");
    assert_eq!(packs.len(), 1, "{packs:?}");
    let listed = model::entries(&packs[0], true).unwrap();
    assert_eq!(listed.len(), 31);
    assert!(
        listed
            .iter()
            .any(|(e, _)| e.run_hash == hash(7) && e.format == "json")
    );
    // What holds the space counts the pack as results, not as files no row names.
    assert_eq!(held(&result, "unreferenced"), 0);
    // Again: nothing is left to pack, and nothing moves.
    let again = f.gc(MaxSize::Off, false).await;
    assert_eq!(again.packs, GcPacks::default());
    assert_eq!(recorded(&f).await, rows);
    assert_eq!(pack_files(&f, "p.py--a"), packs);
    assert_eq!(held(&again, "unreferenced"), 0);
}

#[tokio::test]
async fn with_packing_off_results_stay_files_and_packed_ones_still_read() {
    let f = Fixture::new().await;
    let first = keyed(&f, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    assert_eq!(f.gc(MaxSize::Off, false).await.packs.packed_results, 1);
    let second = keyed(&f, "p.py:a[k=2]", &hash(2), &body(2), OLD).await;
    let off = Limits {
        max_size: MaxSize::Off,
        metadata_max_size: None,
        pack_small: false,
    };
    let result = gc_in(&f.project, MANUAL, off, &GcOptions::default())
        .await
        .unwrap();
    assert_eq!(result.packs.packed_results, 0);
    assert_eq!(result.packs, GcPacks::default());
    assert!(!f.exists(&first) && f.exists(&second));
    let rows = recorded(&f).await;
    assert_eq!(bytes_at(&f, &rows[0].1).unwrap(), body(1));
    assert_eq!(rows[1].1, second);
}

#[tokio::test]
async fn superseded_results_get_packs_of_their_own_and_are_evicted_first() {
    let f = Fixture::new().await;
    for i in 0..10 {
        let node = format!("p.py:a[k={i}]");
        keyed(&f, &node, &hash(i), &body(i), OLD).await;
        keyed(
            &f,
            &node,
            &hash(1000 + i),
            &body(1000 + i),
            "2026-10-02 00:00:00",
        )
        .await;
    }
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 20);
    assert_eq!(result.packs.packs_written, 2);
    // With the limit off, `barca gc` evicts every superseded result: their rows are marked,
    // their pack has no live row left and is deleted. The current results' pack is untouched.
    assert_eq!(result.evicted_files, 10, "{:?}", paths(&result));
    assert!(result.evicted.iter().all(|e| e.tier == "superseded"));
    assert!(result.evicted.iter().all(|e| e.path.contains(".pack#")));
    assert_eq!(result.packs.packs_deleted, 1);
    assert!(result.packs.reclaimed_bytes > 0);
    let left = pack_files(&f, "p.py--a");
    assert_eq!(left.len(), 1);
    let rows = recorded(&f).await;
    for (i, pair) in rows.chunks(2).enumerate() {
        assert!(pair[0].2, "the superseded row of key {i} is marked evicted");
        assert!(bytes_at(&f, &pair[0].1).is_err(), "and its bytes are gone");
        assert!(!pair[1].2);
        assert_eq!(bytes_at(&f, &pair[1].1).unwrap(), body(1000 + i));
    }
    // Under a limit, the current results go too, with their pack.
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(result.evicted_files, 10);
    assert!(result.evicted.iter().all(|e| e.tier == "current"));
    assert_eq!(result.packs.packs_deleted, 1);
    assert_eq!(pack_files(&f, "p.py--a"), Vec::<PathBuf>::new());
    assert!(recorded(&f).await.iter().all(|(_, _, evicted)| *evicted));
}

#[tokio::test]
async fn a_pack_more_than_half_dead_is_written_again_with_its_live_results() {
    let f = Fixture::new().await;
    for i in 0..10 {
        keyed(&f, &format!("p.py:a[k={i}]"), &hash(i), &body(i), OLD).await;
    }
    f.gc(MaxSize::Off, false).await;
    let before = pack_files(&f, "p.py--a");
    let size_before = std::fs::metadata(&before[0]).unwrap().len();
    // Fewer than half dead: left as it is.
    f.sql("UPDATE materializations SET evicted_at = datetime('now') WHERE id <= 4")
        .await;
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs, GcPacks::default());
    assert_eq!(pack_files(&f, "p.py--a"), before);
    // More than half: its four live results move to a new pack and the old one is deleted.
    f.sql("UPDATE materializations SET evicted_at = datetime('now') WHERE id <= 6")
        .await;
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packs_rewritten, 1, "{:?}", result.packs);
    assert_eq!(result.packs.packs_written, 1);
    assert_eq!(result.packs.packs_deleted, 1);
    let after = pack_files(&f, "p.py--a");
    assert_eq!(after.len(), 1);
    assert_ne!(after, before);
    let size_after = std::fs::metadata(&after[0]).unwrap().len();
    assert_eq!(result.packs.reclaimed_bytes, size_before - size_after);
    assert_eq!(model::entries(&after[0], true).unwrap().len(), 4);
    let rows = recorded(&f).await;
    for (i, (node, path, evicted)) in rows.iter().enumerate() {
        assert_eq!(*evicted, i < 6, "{node}");
        if i < 6 {
            assert!(bytes_at(&f, path).is_err(), "{node}: its pack is gone");
        } else {
            assert_eq!(bytes_at(&f, path).unwrap(), body(i), "{node}");
        }
    }
}

#[tokio::test]
async fn nothing_is_packed_or_moved_while_another_run_is_in_progress() {
    let f = Fixture::new().await;
    let mut loose = Vec::new();
    for i in 0..5 {
        loose.push(keyed(&f, &format!("p.py:a[k={i}]"), &hash(i), &body(i), OLD).await);
    }
    f.sql(&format!(
        "INSERT INTO runs (run_id, command, files, status, pid, host) VALUES \
         ('elsewhere', 'get', '[]', 'running', {}, '{}')",
        std::process::id(),
        barca_model::process::local_host()
    ))
    .await;
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 0);
    assert_eq!(
        result.packs.skipped.as_deref(),
        Some("run elsewhere is in progress")
    );
    assert!(loose.iter().all(|rel| f.exists(rel)));
    assert_eq!(pack_files(&f, "p.py--a"), Vec::<PathBuf>::new());
    // The transaction itself refuses too, whatever was looked at before it.
    let pass = pass::Pass {
        project: &f.project,
        own_pin: None,
        settle: Duration::ZERO,
        deadline: None,
        duplicated: Default::default(),
    };
    let mut report = GcPacks::default();
    let left = pass::pack_asset(&pass, &envs(&f.project)[0], "p.py:a", &mut report)
        .await
        .unwrap();
    assert_eq!((left, report.packed_results), (5, 0));
    assert_eq!(
        report.skipped.as_deref(),
        Some("run elsewhere is in progress")
    );
    assert!(loose.iter().all(|rel| f.exists(rel)));
    assert_eq!(
        pack_files(&f, "p.py--a"),
        Vec::<PathBuf>::new(),
        "its pack is removed"
    );
    assert!(
        recorded(&f)
            .await
            .iter()
            .all(|(_, path, _)| !model::is_packed(path))
    );
    // Once it has finished, they are packed.
    f.sql("UPDATE runs SET status = 'success' WHERE run_id = 'elsewhere'")
        .await;
    assert_eq!(f.gc(MaxSize::Off, false).await.packs.packed_results, 5);
}

#[tokio::test]
async fn a_run_of_this_process_keeps_what_it_holds_as_files() {
    let f = Fixture::new().await;
    for i in 0..3 {
        keyed(&f, &format!("p.py:a[k={i}]"), &hash(i), &body(i), OLD).await;
        keyed(&f, &format!("p.py:b[k={i}]"), &hash(10 + i), &body(i), OLD).await;
        keyed(&f, &format!("p.py:c[k={i}]"), &hash(20 + i), &body(i), OLD).await;
    }
    let pin = pin_at("serving-run", f.root());
    // Still planning: it may be about to read any row.
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 0);
    assert_eq!(
        result.packs.skipped.as_deref(),
        Some("a run in this process is planning")
    );
    // Planned: the node it reads and the run hash it decided on stay files.
    pin.nodes(["p.py:a".to_string()]);
    pin.run_hashes([&hash(11)]);
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 5, "{:?}", result.packs);
    let rows = recorded(&f).await;
    for (node, path, _) in &rows {
        let held = node.starts_with("p.py:a[") || node == "p.py:b[k=1]";
        assert_eq!(model::is_packed(path), !held, "{node}");
        assert!(bytes_at(&f, path).is_ok(), "{node}");
    }
    drop(pin);
    assert_eq!(f.gc(MaxSize::Off, false).await.packs.packed_results, 4);
}

#[tokio::test]
async fn a_result_computed_again_since_it_was_packed_keeps_its_new_file() {
    let f = Fixture::new().await;
    let rel = keyed(&f, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    f.gc(MaxSize::Off, false).await;
    assert!(!f.exists(&rel));
    // Computed again (a refresh): the same path, a new row.
    keyed(&f, "p.py:a[k=1]", &hash(1), &body(2), "2026-10-03 00:00:00").await;
    let rows = recorded(&f).await;
    assert!(model::is_packed(&rows[0].1) && rows[1].1 == rel);
    assert_eq!(bytes_at(&f, &rows[1].1).unwrap(), body(2));
    // The next pass packs the new one; the old range is superseded and goes with its pack.
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 1);
    let rows = recorded(&f).await;
    assert!(rows[0].2, "the first result was superseded and evicted");
    assert_eq!(bytes_at(&f, &rows[1].1).unwrap(), body(2));
}

#[tokio::test]
async fn a_pack_no_row_names_and_a_half_written_one_are_leftovers() {
    let f = Fixture::new().await;
    let kept = keyed(&f, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    // What a pass killed after writing its pack, or while writing it, leaves behind.
    let orphan = unnamed(&f, ".barca/artifacts/p.py--a/packs/1-aa.pack", 500, 3600);
    let partial = unnamed(
        &f,
        ".barca/artifacts/p.py--a/packs/.2-bb.pack.tmp",
        300,
        3600,
    );
    f.sql("INSERT INTO runs (run_id, command, files, status) VALUES ('r', 'get', '[]', 'success')")
        .await;
    let result = f.gc(MaxSize::Bytes(1), true).await;
    let mut leftovers: Vec<&str> = result
        .evicted
        .iter()
        .filter(|e| e.tier == "leftovers")
        .map(|e| e.path.as_str())
        .collect();
    leftovers.sort();
    assert_eq!(leftovers, [partial.as_str(), orphan.as_str()]);
    f.gc(MaxSize::Off, false).await;
    assert!(!f.exists(&orphan) && !f.exists(&partial));
    assert!(!f.exists(&kept), "the result itself was packed");
    assert_eq!(bytes_at(&f, &recorded(&f).await[0].1).unwrap(), body(1));
}

#[tokio::test]
async fn the_check_after_a_command_packs_an_asset_once_it_has_enough_settled_results() {
    let f = Fixture::new().await;
    // The first look counts nothing: what is there already waits for a full walk.
    keyed(&f, "p.py:old[k=1]", &hash(5000), &body(1), OLD).await;
    let report = pass::pack_due(&f.project, &own_env(&f), None)
        .await
        .unwrap();
    assert_eq!(report, GcPacks::default());
    let state = read_state(&f.project).unwrap();
    assert_eq!(state.pack[&f.db].through, 1);
    assert!(state.pack[&f.db].loose.is_empty());
    // Below the threshold: counted, not packed.
    let many = pass::LOOSE_BEFORE_PASS as usize;
    for i in 0..many - 1 {
        keyed(&f, &format!("p.py:a[k={i}]"), &hash(i), &body(i), OLD).await;
    }
    keyed(&f, "p.py:few[k=1]", &hash(6000), &body(1), OLD).await;
    let report = pass::pack_due(&f.project, &own_env(&f), None)
        .await
        .unwrap();
    assert_eq!(report.packed_results, 0);
    let state = read_state(&f.project).unwrap();
    assert_eq!(state.pack[&f.db].loose["p.py:a"], many as u64 - 1);
    assert_eq!(state.pack[&f.db].loose["p.py:few"], 1);
    // Past it, with results recorded just now: those wait until they have settled.
    let now = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    for i in many..many + 3 {
        keyed(&f, &format!("p.py:a[k={i}]"), &hash(i), &body(i), &now).await;
    }
    let report = pass::pack_due(&f.project, &own_env(&f), None)
        .await
        .unwrap();
    assert_eq!(report.packed_results, many - 1, "{report:?}");
    assert_eq!(report.packs_written, 1);
    let state = read_state(&f.project).unwrap();
    assert_eq!(
        state.pack[&f.db].loose["p.py:a"], 3,
        "the unsettled ones are still counted"
    );
    assert_eq!(state.pack[&f.db].loose["p.py:few"], 1);
    let rows = recorded(&f).await;
    let packed = rows
        .iter()
        .filter(|(_, path, _)| model::is_packed(path))
        .count();
    assert_eq!(packed, many - 1);
    for (node, path, _) in &rows {
        assert!(bytes_at(&f, path).is_ok(), "{node}");
    }
    // A full walk recounts from what is on disk: also what was there before the first look.
    survey(&f.project, &envs(&f.project)).await.unwrap();
    let state = read_state(&f.project).unwrap();
    assert_eq!(state.pack[&f.db].loose["p.py:a"], 3);
    assert_eq!(state.pack[&f.db].loose["p.py:old"], 1);
}

/// A result recorded before the store was configured is a row with a path of this machine. With
/// a store only the local copies of what the store holds are packed (`with_a_store` below), so
/// it stays a file, as it is not uploaded either.
#[tokio::test]
async fn with_a_store_a_result_recorded_as_a_file_of_this_machine_stays_one() {
    let f = Fixture::new().await;
    std::fs::write(
        f.root().join("barca.toml"),
        format!("[remote]\nuri = \"{}\"\n", f.root().join("store").display()),
    )
    .unwrap();
    std::fs::create_dir_all(f.root().join("store")).unwrap();
    let rel = keyed(&f, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    assert_eq!(envs(&f.project)[0].packing, Packing::Mirror);
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs, GcPacks::default());
    assert!(f.exists(&rel));
}

#[test]
fn an_asset_whose_results_have_not_settled_is_not_due_again_until_they_can_have() {
    let mut count = pass::LooseCount::default();
    count.loose.insert("p.py:a".into(), pass::LOOSE_BEFORE_PASS);
    count
        .loose
        .insert("p.py:few".into(), pass::LOOSE_BEFORE_PASS - 1);
    assert_eq!(count.due(100), ["p.py:a"]);
    count.not_before.insert("p.py:a".into(), 160);
    assert_eq!(count.due(159), Vec::<String>::new());
    assert_eq!(count.due(160), ["p.py:a"]);
}

#[tokio::test]
async fn the_check_after_a_command_does_not_read_an_unsettled_asset_twice() {
    let f = Fixture::new().await;
    assert_eq!(
        pass::pack_due(&f.project, &own_env(&f), None)
            .await
            .unwrap(),
        GcPacks::default()
    );
    let now = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    for i in 0..pass::LOOSE_BEFORE_PASS as usize {
        keyed(&f, &format!("p.py:a[k={i}]"), &hash(i), &body(i), &now).await;
    }
    let report = pass::pack_due(&f.project, &own_env(&f), None)
        .await
        .unwrap();
    assert_eq!(report.packed_results, 0);
    let state = read_state(&f.project).unwrap();
    let count = &state.pack[&f.db];
    assert_eq!(count.loose["p.py:a"], pass::LOOSE_BEFORE_PASS);
    let at = count.not_before["p.py:a"];
    assert!(at > now_secs() && at <= now_secs() + 60, "{at}");
    assert_eq!(count.due(now_secs()), Vec::<String>::new());
}

// ─── what a review of the first version found ───────────────────────────────

fn read_only(path: &Path, yes: bool) {
    use std::os::unix::fs::PermissionsExt;
    let mode = if yes { 0o555 } else { 0o755 };
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[tokio::test]
async fn a_pack_that_cannot_be_written_is_a_warning_and_gc_still_evicts() {
    let f = Fixture::new().await;
    let stuck = keyed(&f, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    let fine = keyed(&f, "p.py:b[k=1]", &hash(2), &body(2), OLD).await;
    // A superseded result, which `barca gc` evicts whatever the limit.
    let old = keyed(&f, "p.py:c[k=1]", &hash(3), &vec![b'1'; 20_000], OLD).await;
    keyed(
        &f,
        "p.py:c[k=1]",
        &hash(4),
        &vec![b'2'; 20_000],
        "2026-10-02 00:00:00",
    )
    .await;
    // `packs/` cannot be created in this asset's directory.
    let asset = f.root().join(".barca/artifacts/p.py--a");
    read_only(&asset, true);
    let result = f.gc(MaxSize::Off, false).await;
    assert!(f.exists(&stuck), "left as a file");
    let why = result.packs.skipped.clone().unwrap_or_default();
    assert!(why.contains("failed to write a pack"), "{why}");
    assert!(!f.exists(&fine), "the other asset was packed");
    assert_eq!(result.packs.packed_results, 1);
    assert_eq!(paths(&result), [("superseded".to_string(), old.clone())]);
    assert!(!f.exists(&old));
    // Over a limit: everything that can go goes, and nothing is packed first.
    let result = f.gc(MaxSize::Bytes(1), false).await;
    read_only(&asset, false);
    assert!(result.evicted_files >= 3, "{:?}", paths(&result));
    assert!(recorded(&f).await.iter().all(|(_, _, evicted)| *evicted));
    assert!(!f.exists(&stuck));
}

#[tokio::test]
async fn evicting_packed_results_for_space_frees_it_in_the_same_pass() {
    let f = Fixture::new().await;
    let big = |i: usize| vec![b'0' + (i % 10) as u8; 8_000];
    for i in 0..100 {
        let created = format!("2026-10-01 00:{:02}:{:02}", i / 60, i % 60);
        keyed(&f, &format!("p.py:a[k={i}]"), &hash(i), &big(i), &created).await;
    }
    let packed = f.gc(MaxSize::Off, false).await;
    assert_eq!(packed.packs.packed_results, 100);
    let pack = pack_files(&f, "p.py--a").remove(0);
    let pack_before = std::fs::metadata(&pack).unwrap().len();
    // A target 40 kB under what is there: five or six results of 8 kB have to go.
    let budget = packed.budget_after_bytes;
    let result = f.gc(Fixture::limit_for(budget - 40_000), false).await;
    assert!(
        (5..=7).contains(&result.evicted_files),
        "{:?}",
        paths(&result)
    );
    // Their pack was written again without them, though far less than half of it was dead.
    assert_eq!(result.packs.packs_rewritten, 1, "{:?}", result.packs);
    let after = pack_files(&f, "p.py--a");
    assert_eq!(after.len(), 1);
    let pack_after = std::fs::metadata(&after[0]).unwrap().len();
    // What is reported is what left the disk.
    assert_eq!(result.packs.reclaimed_bytes, pack_before - pack_after);
    assert_eq!(result.packs.reclaimed_bytes, result.evicted_bytes);
    assert_eq!(
        result.after_bytes,
        result.size_bytes - (pack_before - pack_after)
    );
    assert_eq!(
        result.budget_after_bytes,
        result.budget_before_bytes - (pack_before - pack_after)
    );
    assert!(result.budget_after_bytes <= budget - 40_000);
    // So the next pass under the same limit starts from where this one said it ended (the
    // metadata database may have grown by a page meanwhile), not from 40 kB above it.
    let again = f.gc(Fixture::limit_for(budget - 40_000), true).await;
    assert!(again.evicted_files <= 1, "{:?}", paths(&again));
    // The results that stayed read from the new pack.
    let rows = recorded(&f).await;
    assert_eq!(
        rows.iter().filter(|(_, _, evicted)| *evicted).count(),
        result.evicted_files
    );
    for (i, (node, path, evicted)) in rows.iter().enumerate() {
        if !evicted {
            assert_eq!(bytes_at(&f, path).unwrap(), big(i), "{node}");
        }
    }
}

#[tokio::test]
async fn packed_results_marked_evicted_beside_a_run_are_not_reported_as_freed() {
    let f = Fixture::new().await;
    for i in 0..10 {
        let node = format!("p.py:a[k={i}]");
        keyed(&f, &node, &hash(i), &vec![b'1'; 8_000], OLD).await;
    }
    f.gc(MaxSize::Off, false).await;
    // Their keys are computed again: the packed ones are superseded now, which a pass beside
    // a run elsewhere may still evict, without moving the pack's other results.
    for i in 0..3 {
        let node = format!("p.py:a[k={i}]");
        let h = hash(100 + i);
        keyed(&f, &node, &h, &vec![b'2'; 20_000], "2026-10-02 00:00:00").await;
    }
    f.sql(&format!(
        "INSERT INTO runs (run_id, command, files, status, pid, host) VALUES \
         ('elsewhere', 'get', '[]', 'running', {}, '{}')",
        std::process::id(),
        barca_model::process::local_host()
    ))
    .await;
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(result.evicted_files, 3, "{:?}", paths(&result));
    assert!(result.evicted_bytes > 24_000);
    assert_eq!(result.packs.reclaimed_bytes, 0);
    assert_eq!(
        result.after_bytes, result.size_bytes,
        "nothing left the disk"
    );
    assert_eq!(result.budget_after_bytes, result.budget_before_bytes);
}

#[tokio::test]
async fn a_copy_written_out_of_a_pack_is_kept_while_a_run_is_in_progress() {
    let f = Fixture::new().await;
    f.result("p.py:x", "h-x", 10, OLD).await;
    let copy = unnamed(
        &f,
        ".barca/sql-cache/unpacked/p.py--a/1-aa/13+100.json",
        100,
        3600,
    );
    let download = unnamed(&f, ".barca/sql-cache/s3/bucket/x.json", 100, 3600);
    f.sql(&format!(
        "INSERT INTO runs (run_id, command, files, status, pid, host) VALUES \
         ('elsewhere', 'get', '[]', 'running', {}, '{}')",
        std::process::id(),
        barca_model::process::local_host()
    ))
    .await;
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(
        result.restricted.as_deref(),
        Some("run elsewhere is in progress")
    );
    assert!(f.exists(&copy), "a step of the run may be reading it");
    assert!(!f.exists(&download), "a download is fetched again");
    assert_eq!(
        result.pressure.protected_by_reason.get("active_unpacked"),
        Some(&100)
    );
    // A run of this process holds them too.
    f.sql("UPDATE runs SET status = 'success'").await;
    let pin = pin_at("serving-run", f.root());
    f.gc(MaxSize::Bytes(1), false).await;
    assert!(f.exists(&copy));
    drop(pin);
    // With no run, unused for more than five minutes: a leftover like any other.
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert!(!f.exists(&copy), "{:?}", paths(&result));
}

/// A server without a store: its ledger records paths of the server's own disk, and this
/// machine's results are not what it holds.
#[tokio::test]
async fn an_environment_with_a_server_and_no_store_is_never_packed() {
    let f = Fixture::new().await;
    std::fs::write(
        f.root().join("barca.toml"),
        "[server]\nurl = \"http://127.0.0.1:9\"\n",
    )
    .unwrap();
    let rel = keyed(&f, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    assert_eq!(envs(&f.project)[0].packing, Packing::No);
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs, GcPacks::default());
    assert!(f.exists(&rel));
    assert_eq!(pack_files(&f, "p.py--a"), Vec::<PathBuf>::new());
}

#[tokio::test]
async fn a_pack_deleted_before_its_rows_are_repointed_loses_nothing() {
    let f = Fixture::new().await;
    let mut loose = Vec::new();
    for i in 0..5 {
        loose.push(keyed(&f, &format!("p.py:a[k={i}]"), &hash(i), &body(i), OLD).await);
    }
    // Another `barca gc` deletes the pack as a file no row names, while this pass is stopped
    // between its rename and its repoint.
    pass::BEFORE_REPOINT.with(|h| {
        *h.borrow_mut() = Some(Box::new(|pack: &Path| std::fs::remove_file(pack).unwrap()))
    });
    let result = f.gc(MaxSize::Off, false).await;
    pass::BEFORE_REPOINT.with(|h| *h.borrow_mut() = None);
    assert_eq!(result.packs.packed_results, 0, "{:?}", result.packs);
    assert!(loose.iter().all(|rel| f.exists(rel)), "the files stay");
    for (i, (node, path, _)) in recorded(&f).await.iter().enumerate() {
        assert_eq!(path, &loose[i], "{node} still names its file");
        assert_eq!(bytes_at(&f, path).unwrap(), body(i));
    }
    // The next pass packs them.
    assert_eq!(f.gc(MaxSize::Off, false).await.packs.packed_results, 5);
}

#[tokio::test]
async fn a_file_written_again_just_before_it_is_removed_is_not_the_one_removed() {
    let f = Fixture::new().await;
    let rel = keyed(&f, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    // A run computes the same run hash again and renames its new file into place, after the
    // pass looked at the file and before it removes it.
    pass::BEFORE_UNLINK.with(|h| {
        *h.borrow_mut() = Some(Box::new(|file: &Path| {
            let tmp = file.with_extension("tmp");
            std::fs::write(&tmp, b"[\"computed again\"]").unwrap();
            std::fs::rename(&tmp, file).unwrap();
        }))
    });
    let result = f.gc(MaxSize::Off, false).await;
    pass::BEFORE_UNLINK.with(|h| *h.borrow_mut() = None);
    assert_eq!(result.packs.packed_results, 1);
    assert_eq!(
        std::fs::read(f.root().join(&rel)).unwrap(),
        b"[\"computed again\"]",
        "the new file is still at its path"
    );
    let dir = f.root().join(&rel).parent().unwrap().to_path_buf();
    let names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names.len(), 1, "nothing is left moved aside: {names:?}");
    // The packed row reads what was packed.
    assert_eq!(bytes_at(&f, &recorded(&f).await[0].1).unwrap(), body(1));
}

/// `barca serve` runs the check at its checkpoint before any run has created the database
/// (`.barca/` holds its socket): the check must not open it, which would leave an empty
/// `metadata.db` that the server's first run refuses. Seen in the Python suite when packing
/// became the default.
#[tokio::test]
async fn the_check_before_a_database_exists_creates_none() {
    let f = Fixture::new().await;
    let absent = f.root().join(".barca/envs/later/metadata.db");
    std::fs::create_dir_all(absent.parent().unwrap()).unwrap();
    let env = EnvDb {
        db_path: absent.display().to_string(),
        ..own_env(&f)
    };
    let report = pass::pack_due(&f.project, &env, None).await.unwrap();
    assert_eq!(report.packed_results, 0);
    assert!(!absent.exists(), "the check created {}", absent.display());
    // A stray empty file is left as it is, too.
    std::fs::write(&absent, b"").unwrap();
    pass::pack_due(&f.project, &env, None).await.unwrap();
    assert_eq!(std::fs::metadata(&absent).unwrap().len(), 0);
    assert!(!read_state(&f.project).is_some_and(|s| s.pack.contains_key(&env.db_path)));
}

#[tokio::test]
async fn the_check_after_a_command_rewrites_its_state_only_when_a_count_changed() {
    let f = Fixture::new().await;
    keyed(&f, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    pass::pack_due(&f.project, &own_env(&f), None)
        .await
        .unwrap();
    let state = f.root().join(".barca/gc-state.json");
    let before = std::fs::read(&state).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&state)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(600))
        .unwrap();
    let stamp = std::fs::metadata(&state).unwrap().modified().unwrap();
    // A command that recorded nothing a pass would pack: an unpartitioned result.
    f.result("p.py:whole", "h-whole", 10, OLD).await;
    pass::pack_due(&f.project, &own_env(&f), None)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&state).unwrap(), before);
    assert_eq!(
        std::fs::metadata(&state).unwrap().modified().unwrap(),
        stamp
    );
    // One that did: counted, and written.
    keyed(&f, "p.py:a[k=2]", &hash(2), &body(2), OLD).await;
    pass::pack_due(&f.project, &own_env(&f), None)
        .await
        .unwrap();
    assert_eq!(
        read_state(&f.project).unwrap().pack[&f.db].loose["p.py:a"],
        1
    );
    // An environment a pass may move nothing in is not looked at.
    let remote = EnvDb {
        packing: Packing::No,
        ..own_env(&f)
    };
    keyed(&f, "p.py:a[k=3]", &hash(3), &body(3), OLD).await;
    pass::pack_due(&f.project, &remote, None).await.unwrap();
    assert_eq!(
        read_state(&f.project).unwrap().pack[&f.db].loose["p.py:a"],
        1
    );
}

// ─── With a store: the local copies are packed, the rows and the store are not touched ────

/// A project with a directory store beside it.
async fn with_a_store() -> (Fixture, PathBuf) {
    let f = Fixture::new().await;
    let store = f.root().parent().unwrap().join("store");
    std::fs::create_dir_all(store.join("default/artifacts")).unwrap();
    std::fs::write(
        f.root().join("barca.toml"),
        format!("[remote]\nuri = \"{}\"\n", store.display()),
    )
    .unwrap();
    assert_eq!(envs(&f.project)[0].packing, Packing::Mirror);
    (f, store.join("default/artifacts"))
}

/// A keyed result as a run with a store leaves it: its object in the store, this machine's
/// copy at the same relative path, and a row recording the store location and the digest.
/// Returns (store location, local copy relative to the project).
async fn stored(
    f: &Fixture,
    store: &Path,
    node: &str,
    hash: &str,
    body: &[u8],
    created: &str,
) -> (String, String) {
    let asset = node.split('[').next().unwrap().replace(':', "--");
    let rel = format!("{asset}/{}/{hash}.json", &hash[..2]);
    let at = store.join(&rel);
    let local = format!(".barca/artifacts/{rel}");
    for path in [at.clone(), f.root().join(&local)] {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, body).unwrap();
    }
    let at = at.display().to_string();
    let _g = barca_db::db::db_guard().await;
    let (_h, conn) = barca_db::db::open_conn(&f.db).await.unwrap();
    conn.execute(
        "INSERT INTO materializations (node_id, run_hash, artifact_path, artifact_format, \
         artifact_size_bytes, status, created_at, output_hash) \
         VALUES (?1, ?2, ?3, 'json', ?4, 'success', ?5, ?6)",
        libsql::params![
            node,
            hash,
            at.as_str(),
            body.len() as i64,
            created,
            barca_model::hash::sha256_hex(body)
        ],
    )
    .await
    .unwrap();
    (at, local)
}

/// The local artifact directory, below which the places of packed copies are recorded.
fn local_root(f: &Fixture) -> String {
    envs(&f.project)[0].mirror_root()
}

/// store location -> (place, digest) of every packed local copy.
async fn mirrors(f: &Fixture) -> HashMap<String, (String, String)> {
    barca_db::db::mirror_packs::all_in(&f.db, &local_root(f))
        .await
        .into_iter()
        .map(|m| (m.store_path, (m.place, m.sha256)))
        .collect()
}

fn pending(at: &str, local: &Path) -> barca_db::pending_uploads::PendingUpload {
    barca_db::pending_uploads::PendingUpload {
        store_path: at.to_string(),
        node_id: "p.py:a".to_string(),
        run_hash: None,
        run_id: None,
        local_path: local.display().to_string(),
        error: Some("upload failed".into()),
    }
}

#[tokio::test]
async fn with_a_store_the_local_copies_are_packed_and_the_rows_keep_their_store_locations() {
    let (f, store) = with_a_store().await;
    let mut results = Vec::new();
    for i in 0..20 {
        let node = format!("p.py:a[k={i}]");
        results.push(stored(&f, &store, &node, &hash(i), &body(i), OLD).await);
    }
    // Its upload is pending: the file is what the upload is made from.
    let (waiting_at, waiting) = stored(&f, &store, "p.py:a[k=w]", &hash(50), &body(50), OLD).await;
    barca_db::pending_uploads::record(&f.db, &[pending(&waiting_at, &f.root().join(&waiting))])
        .await
        .unwrap();
    // Recorded without a digest: nothing says which bytes the store holds.
    let (_, undigested) = stored(&f, &store, "p.py:a[k=u]", &hash(51), &body(51), OLD).await;
    f.sql(&format!(
        "UPDATE materializations SET output_hash = NULL WHERE run_hash = '{}'",
        hash(51)
    ))
    .await;
    // Not one key of a partitioned asset.
    let (_, whole) = stored(&f, &store, "p.py:whole", &hash(52), &body(52), OLD).await;
    let before = recorded(&f).await;

    let dry = f.gc(MaxSize::Off, true).await;
    assert_eq!(dry.packs.packed_results, 21, "the pending one is counted");
    assert!(results.iter().all(|(_, local)| f.exists(local)));

    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 20, "{:?}", result.packs);
    assert_eq!(result.packs.packs_written, 1);
    assert_eq!(result.packs.skipped, None);
    // The rows are as they were: the store location of one object each.
    assert_eq!(recorded(&f).await, before);
    let packed = mirrors(&f).await;
    assert_eq!(packed.len(), 20);
    let mut index =
        crate::mirror_packs::Index::load(&f.db, std::path::Path::new(&local_root(&f))).await;
    for (i, (at, local)) in results.iter().enumerate() {
        assert!(!f.exists(local), "{local}");
        assert!(Path::new(at).is_file(), "the store keeps its object");
        let (place, sha256) = &packed[at];
        assert_eq!(model::read(place).unwrap(), body(i));
        assert_eq!(*sha256, barca_model::hash::sha256_hex(&body(i)));
        // What a reader is given, and the object a packed copy is a copy of.
        assert_eq!(
            index.place(at, Some(sha256)).as_deref(),
            Some(place.as_str())
        );
        let layout = envs(&f.project)[0].layout.clone().unwrap();
        assert_eq!(layout.store_for(place).as_deref(), Some(at.as_str()));
    }
    for kept in [&waiting, &undigested, &whole] {
        assert!(f.exists(kept), "{kept}");
    }
    // The pack is a file a row names (through the table): not a leftover, and counted.
    let again = f.gc(MaxSize::Off, false).await;
    assert_eq!(again.packs, GcPacks::default());
    assert_eq!(pack_files(&f, "p.py--a").len(), 1);
    assert_eq!(again.evicted_files, 0, "{:?}", paths(&again));

    // Once its upload is confirmed, the pending one is packed too.
    barca_db::pending_uploads::settle(
        &f.db,
        &[(
            waiting_at.clone(),
            barca_db::pending_uploads::Settled::Uploaded(None),
        )],
    )
    .await
    .unwrap();
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 1);
    assert!(!f.exists(&waiting));
    assert_eq!(
        model::read(&mirrors(&f).await[&waiting_at].0).unwrap(),
        body(50)
    );
}

#[tokio::test]
async fn with_a_store_an_upload_that_became_pending_while_the_pack_was_written_keeps_its_file() {
    let (f, store) = with_a_store().await;
    let (at, local) = stored(&f, &store, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    let (other_at, other) = stored(&f, &store, "p.py:a[k=2]", &hash(2), &body(2), OLD).await;
    // Between the pack's rename and the transaction that records the places: the result is
    // computed again by a run that came and went, and its upload failed.
    let db = f.db.clone();
    let file = f.root().join(&local);
    let hooked_at = at.clone();
    pass::BEFORE_REPOINT.with(|h| {
        *h.borrow_mut() = Some(Box::new(move |_pack| {
            let (db, at, file) = (db.clone(), hooked_at.clone(), file.clone());
            std::thread::spawn(move || {
                barca_db::db::isolate_thread();
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(barca_db::pending_uploads::record(
                        &db,
                        &[pending(&at, &file)],
                    ))
                    .unwrap();
            })
            .join()
            .unwrap();
        }))
    });
    let result = f.gc(MaxSize::Off, false).await;
    pass::BEFORE_REPOINT.with(|h| *h.borrow_mut() = None);
    assert_eq!(result.packs.packed_results, 1, "{:?}", result.packs);
    assert!(f.exists(&local), "the upload is made from this file");
    assert!(!f.exists(&other));
    let packed = mirrors(&f).await;
    assert!(!packed.contains_key(&at));
    assert!(packed.contains_key(&other_at));
}

#[tokio::test]
async fn with_a_store_evicting_a_packed_copy_forgets_it_and_frees_its_pack() {
    let (f, store) = with_a_store().await;
    let big = |i: usize| vec![b'0' + (i % 10) as u8; 8_000];
    let mut results = Vec::new();
    for i in 0..40 {
        let created = format!("2026-10-01 00:00:{i:02}");
        let node = format!("p.py:a[k={i}]");
        results.push(stored(&f, &store, &node, &hash(i), &big(i), &created).await);
    }
    let packed = f.gc(MaxSize::Off, false).await;
    assert_eq!(packed.packs.packed_results, 40);
    let pack = pack_files(&f, "p.py--a").remove(0);
    let pack_before = std::fs::metadata(&pack).unwrap().len();
    // Five or six results of 8 kB have to go: the store holds them, so they may.
    let budget = packed.budget_after_bytes;
    let result = f.gc(Fixture::limit_for(budget - 40_000), false).await;
    assert!(
        (5..=7).contains(&result.evicted_files),
        "{:?}",
        paths(&result)
    );
    assert_eq!(result.packs.packs_rewritten, 1, "{:?}", result.packs);
    let after = pack_files(&f, "p.py--a");
    assert_eq!(after.len(), 1);
    let pack_after = std::fs::metadata(&after[0]).unwrap().len();
    assert_eq!(result.packs.reclaimed_bytes, pack_before - pack_after);
    assert_eq!(result.packs.reclaimed_bytes, result.evicted_bytes);
    // An evicted result has no local copy: no entry, and its row is marked. The rest read
    // from the pack that was written again.
    let left = mirrors(&f).await;
    assert_eq!(left.len(), 40 - result.evicted_files);
    let mut evicted = 0;
    for (i, (at, _)) in results.iter().enumerate() {
        match left.get(at) {
            Some((place, _)) => assert_eq!(model::read(place).unwrap(), big(i)),
            None => {
                evicted += 1;
                assert!(f.evicted_at(at).await.is_some(), "{at}");
            }
        }
        assert!(Path::new(at).is_file(), "the store is not touched");
    }
    assert_eq!(evicted, result.evicted_files);
    // Everything evicted: the pack goes, and no entry is left.
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(result.packs.packs_deleted, 1, "{:?}", result.packs);
    assert!(pack_files(&f, "p.py--a").is_empty());
    assert!(mirrors(&f).await.is_empty());
}

#[tokio::test]
async fn with_a_store_a_copy_fetched_or_computed_again_is_a_file_until_the_next_pass() {
    let (f, store) = with_a_store().await;
    let (at, local) = stored(&f, &store, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    let (kept_at, _) = stored(&f, &store, "p.py:a[k=2]", &hash(2), &body(2), OLD).await;
    f.gc(MaxSize::Off, false).await;
    let first = mirrors(&f).await[&at].clone();
    // Computed again at the same location with other bytes (a refresh of a function that is
    // not deterministic): a new row, a new file, and the store's object replaced.
    stored(
        &f,
        &store,
        "p.py:a[k=1]",
        &hash(1),
        &body(7),
        "2026-10-03 00:00:00",
    )
    .await;
    let new_digest = barca_model::hash::sha256_hex(&body(7));
    // A reader is given the file: the packed copy is not the recorded bytes any more.
    let mut index =
        crate::mirror_packs::Index::load(&f.db, std::path::Path::new(&local_root(&f))).await;
    assert_eq!(index.place(&at, Some(&new_digest)), None);
    assert!(
        index
            .place(&kept_at, Some(&barca_model::hash::sha256_hex(&body(2))))
            .is_some()
    );
    // The check after a command counts the new row, and the next pass packs the new file.
    let mut count = pass::LooseCount::default();
    let env = envs(&f.project).remove(0);
    count.update(&env).await.unwrap();
    assert_eq!(count.loose["p.py:a"], 1);
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 1, "{:?}", result.packs);
    assert!(!f.exists(&local));
    let second = mirrors(&f).await[&at].clone();
    assert_ne!(first.0, second.0);
    assert_eq!(second.1, new_digest);
    assert_eq!(model::read(&second.0).unwrap(), body(7));
    let mut index =
        crate::mirror_packs::Index::load(&f.db, std::path::Path::new(&local_root(&f))).await;
    assert_eq!(index.place(&at, Some(&new_digest)), Some(second.0));
}

#[tokio::test]
async fn with_a_store_what_a_killed_pass_left_is_finished_by_the_next_gc() {
    let (f, store) = with_a_store().await;
    let (at, local) = stored(&f, &store, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    f.gc(MaxSize::Off, false).await;
    let (place, sha256) = mirrors(&f).await[&at].clone();
    // Killed after the place was recorded and before the file was removed: both are there.
    std::fs::write(f.root().join(&local), body(1)).unwrap();
    let mut index =
        crate::mirror_packs::Index::load(&f.db, std::path::Path::new(&local_root(&f))).await;
    assert_eq!(index.place(&at, Some(&sha256)), Some(place));
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 1, "{:?}", result.packs);
    assert!(!f.exists(&local));
    let (place, _) = mirrors(&f).await[&at].clone();
    assert_eq!(model::read(&place).unwrap(), body(1));
    // The pack it was in first holds nothing that is read and nothing names it: a leftover,
    // deleted once it is older than a pass that is still writing could have left it.
    assert_eq!(pack_files(&f, "p.py--a").len(), 2);
    for pack in pack_files(&f, "p.py--a") {
        std::fs::File::options()
            .write(true)
            .open(&pack)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(600))
            .unwrap();
    }
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(pack_files(&f, "p.py--a").len(), 1, "{:?}", paths(&result));
    assert_eq!(model::read(&mirrors(&f).await[&at].0).unwrap(), body(1));

    // A pack that is gone (deleted by an older barca, or a database restored on another
    // machine): no local copy, and the next gc forgets nothing it should not.
    std::fs::remove_file(&pack_files(&f, "p.py--a")[0]).unwrap();
    let mut index =
        crate::mirror_packs::Index::load(&f.db, std::path::Path::new(&local_root(&f))).await;
    assert_eq!(index.place(&at, Some(&sha256)), None);
}

#[tokio::test]
async fn with_a_store_nothing_is_packed_while_another_run_is_in_progress() {
    let (f, store) = with_a_store().await;
    let (at, local) = stored(&f, &store, "p.py:a[k=1]", &hash(1), &body(1), OLD).await;
    f.sql(&format!(
        "INSERT INTO runs (run_id, command, files, status, pid, host) VALUES \
         ('elsewhere', 'get', '[]', 'running', {}, '{}')",
        std::process::id(),
        barca_model::process::local_host()
    ))
    .await;
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 0);
    assert_eq!(
        result.packs.skipped.as_deref(),
        Some("run elsewhere is in progress")
    );
    assert!(f.exists(&local));
    assert!(mirrors(&f).await.is_empty());
    assert!(pack_files(&f, "p.py--a").is_empty());
    f.sql("UPDATE runs SET status = 'success'").await;
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.packs.packed_results, 1);
    assert!(mirrors(&f).await.contains_key(&at));
}

/// A pass with no deadline that packs what is there now, reading `rows` rows of an asset at a
/// time.
fn paged<'a>(f: &'a Fixture, rows: usize, deadline: Option<Instant>) -> pass::Pass<'a> {
    pass::PAGE_ROWS_IN_TEST.with(|r| r.set(Some(rows)));
    pass::PAGES_READ.with(|pages| pages.set(0));
    pass::Pass {
        project: &f.project,
        own_pin: None,
        settle: Duration::ZERO,
        deadline,
        duplicated: Default::default(),
    }
}

/// #655: a pass reads an asset a page of its keys at a time. What it packs is what a pass that
/// read every row at once packs: every result once, superseded ones apart from current ones,
/// and every row still reads its bytes.
#[tokio::test]
async fn an_asset_is_packed_a_page_of_its_keys_at_a_time() {
    let f = Fixture::new().await;
    let mut expected = Vec::new();
    for i in 0..25 {
        let node = format!("p.py:a[k={i:02}]");
        // The first five keys have an older, superseded result too.
        if i < 5 {
            keyed(&f, &node, &hash(1000 + i), &body(1000 + i), OLD).await;
            expected.push((node.clone(), body(1000 + i)));
        }
        keyed(&f, &node, &hash(i), &body(i), "2026-10-02 00:00:00").await;
        expected.push((node, body(i)));
    }
    let mut report = GcPacks::default();
    let left = pass::pack_asset(&paged(&f, 7, None), &own_env(&f), "p.py:a", &mut report)
        .await
        .unwrap();
    assert_eq!(left, 0);
    assert_eq!(report.packed_results, 30, "{report:?}");
    assert!(
        pass::PAGES_READ.with(|pages| pages.get()) >= 4,
        "30 rows, at most 7 a page"
    );
    let rows = recorded(&f).await;
    assert_eq!(rows.len(), 30);
    let mut superseded_packs = HashSet::new();
    let mut current_packs = HashSet::new();
    for ((node, path, evicted), (expected_node, bytes)) in rows.iter().zip(&expected) {
        assert_eq!(node, expected_node);
        assert!(model::is_packed(path), "{node} is at {path}");
        assert!(!evicted);
        assert_eq!(&bytes_at(&f, path).unwrap(), bytes, "{node}");
        let pack = model::packed(path).unwrap().pack.to_string();
        if *bytes == body(1000) || bytes.starts_with(b"{\"k\": 100") {
            superseded_packs.insert(pack);
        } else {
            current_packs.insert(pack);
        }
    }
    assert!(superseded_packs.is_disjoint(&current_packs));
    // No result is left as a file, and a second pass finds nothing.
    let loose: Vec<_> = walk(&f.project, true)
        .files
        .into_iter()
        .filter(|(path, _, _)| path.extension().is_some_and(|e| e == "json"))
        .collect();
    assert_eq!(loose, Vec::new());
    let mut again = GcPacks::default();
    let left = pass::pack_asset(&paged(&f, 7, None), &own_env(&f), "p.py:a", &mut again)
        .await
        .unwrap();
    assert_eq!((left, again), (0, GcPacks::default()));
    pass::PAGE_ROWS_IN_TEST.with(|r| r.set(None));
}

/// A file two keys name, with the keys in different pages: the file is packed with the first
/// page that names it, both rows are moved, and the later page does not read it again.
#[tokio::test]
async fn a_result_two_keys_in_different_pages_name_is_packed_once() {
    let f = Fixture::new().await;
    for i in 0..12 {
        keyed(&f, &format!("p.py:a[k={i:02}]"), &hash(i), &body(i), OLD).await;
    }
    f.sql(
        "INSERT INTO materializations (node_id, run_hash, artifact_path, artifact_format, \
         artifact_size_bytes, status, created_at, output_hash) \
         SELECT 'p.py:a[k=99]', run_hash, artifact_path, artifact_format, \
         artifact_size_bytes, status, created_at, output_hash FROM materializations \
         WHERE node_id = 'p.py:a[k=00]'",
    )
    .await;
    let mut report = GcPacks::default();
    let left = pass::pack_asset(&paged(&f, 4, None), &own_env(&f), "p.py:a", &mut report)
        .await
        .unwrap();
    assert_eq!(left, 0);
    assert_eq!(report.packed_results, 12, "12 files: {report:?}");
    let rows = recorded(&f).await;
    let at = |node: &str| {
        rows.iter()
            .find(|(n, _, _)| n == node)
            .map(|(_, path, _)| path.clone())
            .unwrap()
    };
    assert_eq!(at("p.py:a[k=00]"), at("p.py:a[k=99]"));
    assert!(model::is_packed(&at("p.py:a[k=99]")));
    for (node, path, _) in &rows {
        assert!(bytes_at(&f, path).is_ok(), "{node}");
    }
    assert_eq!(bytes_at(&f, &at("p.py:a[k=99]")).unwrap(), body(0));
    pass::PAGE_ROWS_IN_TEST.with(|r| r.set(None));
}

/// A pass that is out of time reads one page and counts the rest: what it reports as left is
/// every loose result of the asset, as when it read them all.
#[tokio::test]
async fn a_pass_out_of_time_counts_the_keys_it_did_not_read() {
    let f = Fixture::new().await;
    for i in 0..20 {
        keyed(&f, &format!("p.py:a[k={i:02}]"), &hash(i), &body(i), OLD).await;
    }
    // Not counted: another asset's, and a result that is never packed.
    keyed(&f, "p.py:ab[k=1]", &hash(500), &body(500), OLD).await;
    keyed(&f, "p.py:a[k=zz]", &hash(501), &vec![b'1'; 20_000], OLD).await;
    let mut report = GcPacks::default();
    let over = paged(&f, 6, Some(Instant::now()));
    let left = pass::pack_asset(&over, &own_env(&f), "p.py:a", &mut report)
        .await
        .unwrap();
    assert_eq!(left, 20);
    assert_eq!(report, GcPacks::default());
    assert_eq!(pass::PAGES_READ.with(|pages| pages.get()), 1);
    assert!(
        recorded(&f)
            .await
            .iter()
            .all(|(_, path, _)| !model::is_packed(path))
    );
    pass::PAGE_ROWS_IN_TEST.with(|r| r.set(None));
}

/// With a store, the local copies are read a page of the asset's keys at a time too.
#[tokio::test]
async fn with_a_store_an_asset_is_packed_a_page_of_its_keys_at_a_time() {
    let (f, store) = with_a_store().await;
    let mut results = Vec::new();
    for i in 0..20 {
        let node = format!("p.py:a[k={i:02}]");
        results.push(stored(&f, &store, &node, &hash(i), &body(i), OLD).await);
    }
    let before = recorded(&f).await;
    pass::PAGE_ROWS_IN_TEST.with(|r| r.set(Some(6)));
    pass::PAGES_READ.with(|pages| pages.set(0));
    let result = f.gc(MaxSize::Off, false).await;
    pass::PAGE_ROWS_IN_TEST.with(|r| r.set(None));
    assert_eq!(result.packs.packed_results, 20, "{:?}", result.packs);
    assert!(pass::PAGES_READ.with(|pages| pages.get()) >= 4);
    assert_eq!(recorded(&f).await, before);
    assert_eq!(mirrors(&f).await.len(), 20);
    assert!(results.iter().all(|(_, local)| !f.exists(local)));
}
