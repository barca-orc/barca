//! The pack pass: `barca gc` and the check after a command move the small results of a
//! partitioned asset out of their own files into pack files (`barca_model::packs`), and give
//! back the space of packs whose results are gone (`docs/engineering/artifact-packs.md`).
//!
//! **What is packed.** A result that is all of: the result of one key of a partitioned asset
//! (its node id has a key); recorded as a file under this project's artifact directory, in an
//! environment with no separate artifact store; JSON or pickle; at most [`MAX_RESULT_BYTES`];
//! named by a row that is not marked evicted; and, in the check after a command, recorded at
//! least [`SETTLE`] ago. Current results (the newest of their key) and superseded ones go into
//! different packs, so a pack of superseded results is evicted as one.
//!
//! **One asset at a time** ([`pack_asset`]), a pack per batch of at most [`MAX_PACK_ENTRIES`]
//! results or [`MAX_PACK_BYTES`]:
//!
//! 1. Copy each result's file into a new pack, checking its bytes against the row's
//!    `output_hash`. The pack is written beside its final name, synced and renamed.
//! 2. In one transaction: check that no other run is in progress ([`repoint`]), then point each
//!    row at its range, compare-and-set on the path it was read with.
//! 3. Delete the files whose rows were repointed.
//!
//! Stopped anywhere (Ctrl-C, `kill -9`, power), every result is still read: before the commit of
//! step 2 the rows name the files, which are untouched, and the pack is a file no row names (a
//! tier-1 leftover); after it the rows name ranges of a pack that was synced before the
//! transaction began, and the files that are left are leftovers.
//!
//! **Beside runs.** A row is repointed only inside a transaction that first finds no run of
//! another process in progress in this environment (a run registers itself before it reads a
//! row, so it either shows here or reads the row after the commit), and skips what the runs of
//! this process hold ([`super::Pin`]: their run hashes and nodes; a run still planning stops
//! the batch). A stopped batch removes its pack and leaves the files as they were.
//!
//! **Giving space back** ([`reclaim`]). Evicting a packed result marks its row `evicted_at` and
//! frees nothing by itself. A pack no live row names is deleted; a pack more than half of which
//! is dead is written again with its live results, under the same three steps.

use super::{EnvDb, Project, pinned_except};
use barca_db::db;
use barca_model::BarcaError;
use barca_model::packs::{self, Entry, Writer};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// The largest result that is packed. Larger ones keep a file of their own: the gain of a pack
/// is the file it saves, which is most of a result of a few bytes and nothing of a large one.
pub(super) const MAX_RESULT_BYTES: u64 = 16 * 1024;

/// A pack is closed at this size.
pub(super) const MAX_PACK_BYTES: u64 = 64 << 20;

/// A pack holds at most this many results: its rows are repointed in one transaction, which
/// holds the database's write lock for that long.
pub(super) const MAX_PACK_ENTRIES: usize = 4096;

/// The check after a command packs an asset once it has recorded this many small loose
/// results since its last pass.
pub(super) const LOOSE_BEFORE_PASS: u64 = 1000;

/// The check after a command leaves a result recorded more recently than this as a file.
pub(super) const SETTLE: Duration = Duration::from_secs(60);

/// What a pack pass did: the `packs` object of `barca gc`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcPacks {
    /// Results moved from a file of their own into a pack (under `--dry-run`: how many are
    /// small enough to be).
    pub packed_results: usize,
    /// Their bytes.
    pub packed_bytes: u64,
    /// Pack files written: new packs, and packs written again with their live results.
    pub packs_written: usize,
    /// Of those, packs written again because more than half of the old one was dead.
    pub packs_rewritten: usize,
    /// Packs deleted: no live row named a result in them, or their results were moved.
    pub packs_deleted: usize,
    /// Bytes given back by deleting and rewriting packs.
    pub reclaimed_bytes: u64,
    /// Why results were left as files (another run in progress, `[cache] pack_small = false`),
    /// or `null`.
    pub skipped: Option<String>,
}

/// One pass: whose runs it works beside, and how long it may take.
pub(super) struct Pass<'a> {
    pub project: &'a Project,
    /// The pin of the command this pass ends, which holds nothing against it.
    pub own_pin: Option<u64>,
    /// Results recorded more recently than this stay files.
    pub settle: Duration,
    pub deadline: Option<Instant>,
}

impl Pass<'_> {
    fn out_of_time(&self) -> bool {
        self.deadline.is_some_and(|d| Instant::now() >= d)
    }
}

/// One result's move from one recorded path to another.
struct Move {
    from: String,
    to: String,
    run_hash: Option<String>,
    /// The base node id of the result.
    base: String,
    /// The newest row id read at `from`: a row recorded there since keeps its path.
    through: i64,
}

/// What [`repoint`] did.
enum Repointed {
    /// Nothing was changed: a run is in progress.
    Blocked(String),
    /// For each move, whether a row was repointed.
    Done(Vec<bool>),
}

/// Point the rows of `moves` at their new paths, in one transaction that first checks that
/// nothing else may be reading them: no run of another process in progress in this
/// environment, and no run of this process still planning. A move whose run hash or node a run
/// of this process holds is skipped.
async fn repoint(pass: &Pass<'_>, env: &EnvDb, moves: &[&Move]) -> Result<Repointed, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to repoint packed results: {e}"));
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(&env.db_path).await?;
    let done = db::with_tx(&conn, "BEGIN IMMEDIATE", "pack repoint", async {
        let pinned = pinned_except(&pass.project.root, pass.own_pin);
        if pinned.unresolved {
            return Ok(Repointed::Blocked(
                "a run in this process is planning".to_string(),
            ));
        }
        let live = db::live_runs(&conn, &env.db_path).await;
        if let Some(run) = live.iter().find(|id| !pinned.run_ids.contains(*id)) {
            return Ok(Repointed::Blocked(format!("run {run} is in progress")));
        }
        let mut flags = Vec::with_capacity(moves.len());
        for m in moves {
            let held = pinned.nodes.contains(&m.base)
                || m.run_hash
                    .as_ref()
                    .is_some_and(|h| pinned.run_hashes.contains(h));
            flags.push(
                !held
                    && db::packs::repoint(&conn, &m.from, &m.to, m.through)
                        .await
                        .map_err(failed)?
                        > 0,
            );
        }
        Ok(Repointed::Done(flags))
    })
    .await?;
    // The rows are durable before a file they named is deleted.
    let _ = std::fs::File::open(format!("{}-wal", env.db_path)).and_then(|f| f.sync_all());
    Ok(done)
}

/// `<asset>/<hh>/<name>` below an artifact tree of the project: where a worker writes a
/// result, and the only place a pass takes one from.
fn in_asset_dir(project: &Project, trees: &[PathBuf], file: &Path) -> bool {
    let key = project.key(file);
    trees.iter().any(|tree| {
        key.strip_prefix(tree)
            .is_ok_and(|rest| rest.components().count() == 3)
    })
}

/// The recorded path's directory two levels up, as recorded: the asset's directory.
fn asset_dir_of(recorded: &str) -> Option<&str> {
    let (dir, _name) = recorded.rsplit_once('/')?;
    let (asset, _hh) = dir.rsplit_once('/')?;
    (!asset.is_empty()).then_some(asset)
}

/// A file's identity, to tell that the one deleted is the one that was packed.
fn identity(meta: &std::fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    (meta.dev(), meta.ino())
}

/// The format a packed path's extension stands for, when it is one a pack holds.
fn packable(format: &str, recorded: &str) -> bool {
    matches!(
        (format, recorded.rsplit_once('.').map(|(_, ext)| ext)),
        ("json", Some("json")) | ("pickle", Some("pkl"))
    )
}

/// One loose result a pass may pack.
struct Loose {
    recorded: String,
    file: PathBuf,
    asset_dir: String,
    /// Whether some row that names it is the newest of its key.
    current: bool,
    node_base: String,
    run_hash: String,
    format: String,
    size_bytes: u64,
    output_hash: Option<String>,
    /// The newest row id at the path.
    last_id: i64,
}

/// The loose results of `base` that may be packed now, and how many more will be once they
/// have settled.
async fn eligible(
    pass: &Pass<'_>,
    env: &EnvDb,
    base: &str,
) -> Result<(Vec<Loose>, usize), BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let rows = {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&env.db_path).await?;
        db::packs::asset_results(&conn, base)
            .await
            .map_err(failed)?
    };
    let mut newest: HashMap<&str, i64> = HashMap::new();
    for row in &rows {
        let slot = newest.entry(row.node_id.as_str()).or_insert(row.id);
        *slot = (*slot).max(row.id);
    }
    let mut by_path: HashMap<&str, Vec<&db::packs::ResultRow>> = HashMap::new();
    for row in &rows {
        if !packs::is_packed(&row.path) && !row.path.contains("://") {
            by_path.entry(row.path.as_str()).or_default().push(row);
        }
    }
    let trees = pass.project.artifact_trees();
    let settled_before = barca_model::time::now_secs_f64() - pass.settle.as_secs_f64();
    let mut out = Vec::new();
    let mut unsettled = 0;
    for (path, rows) in by_path {
        // The newest row at the path is what the file holds.
        let Some(last) = rows.iter().max_by_key(|r| r.id) else {
            continue;
        };
        let (Some(run_hash), Some(asset_dir)) = (&last.run_hash, asset_dir_of(path)) else {
            continue;
        };
        if rows.iter().all(|r| r.evicted)
            || rows.iter().any(|r| r.size_bytes > MAX_RESULT_BYTES)
            || !packable(&last.format, path)
            || run_hash.contains([' ', '\n'])
        {
            continue;
        }
        let Some(file) = pass.project.owned(Path::new(path)) else {
            continue;
        };
        if !in_asset_dir(pass.project, &trees, &file) {
            continue;
        }
        if !pass.settle.is_zero()
            && !barca_model::time::parse_db_timestamp(&last.created_at)
                .is_some_and(|at| at <= settled_before)
        {
            unsettled += 1;
            continue;
        }
        out.push(Loose {
            recorded: path.to_string(),
            file,
            asset_dir: asset_dir.to_string(),
            current: rows
                .iter()
                .any(|r| newest.get(r.node_id.as_str()) == Some(&r.id)),
            node_base: base.to_string(),
            run_hash: run_hash.clone(),
            format: last.format.clone(),
            size_bytes: last.size_bytes,
            output_hash: last.output_hash.clone(),
            last_id: last.id,
        });
    }
    // Superseded results first, in packs of their own; by path, so a pass is the same twice.
    out.sort_by(|a, b| {
        (a.current, &a.asset_dir, &a.recorded).cmp(&(b.current, &b.asset_dir, &b.recorded))
    });
    Ok((out, unsettled))
}

/// A result copied into a pack that is being written.
struct Copied {
    mv: Move,
    file: PathBuf,
    identity: (u64, u64),
    bytes: u64,
}

/// Copy `batch` into one new pack. A file that is not there, is not a regular file, or does not
/// hold what its row records is left out. `None` when nothing was copied.
fn write_pack(batch: &[Loose]) -> std::io::Result<Option<(PathBuf, Vec<Copied>)>> {
    let Some(first) = batch.first() else {
        return Ok(None);
    };
    let Some(asset_abs) = first.file.parent().and_then(Path::parent) else {
        return Ok(None);
    };
    let mut writer = Writer::create(&asset_abs.join(packs::PACKS_DIR))?;
    let pack_name = writer
        .path()
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let pack_recorded = format!("{}/{}/{pack_name}", first.asset_dir, packs::PACKS_DIR);
    let mut copied = Vec::with_capacity(batch.len());
    for loose in batch {
        let Ok(meta) = std::fs::symlink_metadata(&loose.file) else {
            continue;
        };
        if !meta.is_file() || meta.len() != loose.size_bytes || meta.len() > MAX_RESULT_BYTES {
            continue;
        }
        let Ok(bytes) = std::fs::read(&loose.file) else {
            continue;
        };
        let sha256 = barca_model::hash::sha256_hex(&bytes);
        if bytes.len() as u64 != loose.size_bytes
            || loose.output_hash.as_ref().is_some_and(|h| *h != sha256)
        {
            continue;
        }
        let entry = Entry {
            run_hash: loose.run_hash.clone(),
            format: loose.format.clone(),
            length: bytes.len() as u64,
            sha256,
        };
        let at = writer.append(&entry, &bytes)?;
        let ext = &loose.recorded[loose.recorded.rfind('.').unwrap_or(loose.recorded.len())..];
        copied.push(Copied {
            mv: Move {
                from: loose.recorded.clone(),
                to: packs::range_path(&pack_recorded, at, entry.length, ext),
                run_hash: Some(loose.run_hash.clone()),
                base: loose.node_base.clone(),
                through: loose.last_id,
            },
            file: loose.file.clone(),
            identity: identity(&meta),
            bytes: entry.length,
        });
    }
    if copied.is_empty() {
        return Ok(None);
    }
    Ok(Some((writer.finish()?, copied)))
}

/// A point where the crash tests stop the process (`barca_model::test_hooks::pack_crash`).
fn crash_point(name: &str) {
    if barca_model::test_hooks::pack_crash().is_some_and(|at| at == name) {
        std::process::abort();
    }
}

/// Pack the eligible loose results of `base`. Returns how many are still loose and will be
/// eligible later (not settled yet, or the pass ran out of time or was stopped by a run).
pub(super) async fn pack_asset(
    pass: &Pass<'_>,
    env: &EnvDb,
    base: &str,
    report: &mut GcPacks,
) -> Result<usize, BarcaError> {
    let io = |e: std::io::Error| BarcaError::Other(format!("failed to write a pack: {e}"));
    let (loose, unsettled) = eligible(pass, env, base).await?;
    let mut left = unsettled + loose.len();
    let mut start = 0;
    while start < loose.len() {
        if pass.out_of_time() {
            break;
        }
        let first = &loose[start];
        let mut end = start;
        let mut bytes = 0u64;
        while end < loose.len()
            && end - start < MAX_PACK_ENTRIES
            && bytes < MAX_PACK_BYTES
            && loose[end].current == first.current
            && loose[end].asset_dir == first.asset_dir
        {
            bytes += packs::entry_bytes(
                &loose[end].run_hash,
                &loose[end].format,
                loose[end].size_bytes,
            );
            end += 1;
        }
        let batch = &loose[start..end];
        start = end;
        let Some((pack, copied)) = write_pack(batch).map_err(io)? else {
            left -= batch.len();
            continue;
        };
        crash_point("after-pack-written");
        let moves: Vec<&Move> = copied.iter().map(|c| &c.mv).collect();
        let flags = match repoint(pass, env, &moves).await {
            Ok(Repointed::Done(flags)) => flags,
            Ok(Repointed::Blocked(why)) => {
                let _ = std::fs::remove_file(&pack);
                report.skipped = Some(why);
                return Ok(left);
            }
            Err(e) => {
                let _ = std::fs::remove_file(&pack);
                return Err(e);
            }
        };
        crash_point("after-repoint");
        let mut packed = 0;
        for (c, repointed) in copied.iter().zip(&flags) {
            if !repointed {
                continue;
            }
            packed += 1;
            report.packed_bytes += c.bytes;
            // Only the file that was copied: one written since (the result computed again) is
            // another inode, and has a row of its own.
            if std::fs::symlink_metadata(&c.file).is_ok_and(|m| identity(&m) == c.identity) {
                let _ = std::fs::remove_file(&c.file);
            }
            if packed == 1 {
                crash_point("after-first-unlink");
            }
        }
        left -= batch.len();
        if packed == 0 {
            // Every row moved on since it was read: nothing names the pack.
            let _ = std::fs::remove_file(&pack);
        } else {
            report.packed_results += packed;
            report.packs_written += 1;
        }
    }
    Ok(left)
}

/// The base node ids with a loose result a pass may pack, and how many each has, read from
/// every row of `env` (a chunk at a time): the recount `barca gc` packs from, which also finds
/// results recorded before packing existed.
pub(super) async fn recount(env: &EnvDb) -> Result<HashMap<String, (u64, u64)>, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let rows = super::scan(
        &env.db_path,
        "node_id, COALESCE(artifact_size_bytes, 0)",
        &db::packs::loose_small_filter(MAX_RESULT_BYTES),
        |row| {
            Ok((
                row.get::<String>(1).map_err(failed)?,
                row.get::<i64>(2).unwrap_or(0).max(0) as u64,
            ))
        },
    )
    .await?;
    let mut out: HashMap<String, (u64, u64)> = HashMap::new();
    for (node_id, bytes) in rows {
        let base = node_id.split('[').next().unwrap_or(&node_id);
        let slot = out.entry(base.to_string()).or_default();
        slot.0 += 1;
        slot.1 += bytes;
    }
    Ok(out)
}

/// The packs the rows of a survey name, as (environment, pack as recorded).
pub(super) fn named_packs(rows: &[super::plan::Row]) -> BTreeSet<(String, String)> {
    rows.iter()
        .filter_map(|r| {
            packs::packed(&r.recorded).map(|range| (r.env.clone(), range.pack.to_string()))
        })
        .collect()
}

/// Give back the space of `named` packs whose results are gone: delete a pack no live row
/// names, and (when `rewrite` allows moving live results: no other run in progress) write a
/// pack again with its live results when more than half of it is dead.
pub(super) async fn reclaim(
    pass: &Pass<'_>,
    envs: &[EnvDb],
    named: &BTreeSet<(String, String)>,
    rewrite: bool,
    report: &mut GcPacks,
) -> Result<(), BarcaError> {
    for (env_name, pack) in named {
        if pass.out_of_time() {
            break;
        }
        let Some(env) = envs.iter().find(|e| &e.env == env_name) else {
            continue;
        };
        let Some(file) = pass.project.owned(Path::new(pack)) else {
            continue;
        };
        let Ok(size) = std::fs::metadata(&file).map(|m| m.len()) else {
            continue;
        };
        let live = live_ranges(env, pack).await?;
        // Another environment's rows naming this file: not this pass's to move. Every
        // environment is asked, also under `barca gc --env`.
        let mut elsewhere = false;
        for other in super::envs(pass.project)
            .iter()
            .filter(|e| e.env != env.env)
        {
            elsewhere |= !live_ranges(other, pack).await?.is_empty();
        }
        if elsewhere {
            continue;
        }
        if live.is_empty() {
            if delete_dead(env, pack, &file).await? {
                report.packs_deleted += 1;
                report.reclaimed_bytes += size;
            }
            continue;
        }
        let live_bytes: u64 = live
            .iter()
            .filter_map(|(path, (run_hash, _))| {
                let range = packs::packed(path)?;
                Some(packs::entry_bytes(
                    run_hash.as_deref().unwrap_or(""),
                    barca_model::artifact_format::format_of(path),
                    range.length,
                ))
            })
            .sum::<u64>()
            + packs::MAGIC.len() as u64;
        if !rewrite || live_bytes.saturating_mul(2) >= size {
            continue;
        }
        match rewrite_pack(pass, env, pack, &file, &live).await {
            Ok(Some(new_size)) => {
                report.packs_written += 1;
                report.packs_rewritten += 1;
                report.packs_deleted += 1;
                report.reclaimed_bytes += size.saturating_sub(new_size);
            }
            Ok(None) => {}
            Err(e) => barca_model::errln!(
                "[barca] warning: could not rewrite the pack {}: {e}; left as it is",
                file.display()
            ),
        }
    }
    Ok(())
}

/// A live row of a range: its run hash and base node id.
type Holder = (Option<String>, String);

/// The ranges of `pack` a live row of `env` names, with one such row's run hash and node.
async fn live_ranges(env: &EnvDb, pack: &str) -> Result<HashMap<String, Holder>, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(&env.db_path).await?;
    Ok(db::packs::rows_of_pack(&conn, pack)
        .await
        .map_err(failed)?
        .into_iter()
        .filter(|r| r.live)
        .map(|r| {
            let base = r.node_id.split('[').next().unwrap_or("").to_string();
            (r.path, (r.run_hash, base))
        })
        .collect())
}

/// Delete `file` if, looked at again under the database lock, still no live row names a range
/// of `pack`.
async fn delete_dead(env: &EnvDb, pack: &str, file: &Path) -> Result<bool, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(&env.db_path).await?;
    let rows = db::packs::rows_of_pack(&conn, pack).await.map_err(failed)?;
    if rows.iter().any(|r| r.live) {
        return Ok(false);
    }
    Ok(std::fs::remove_file(file).is_ok())
}

/// Write the live results of `pack` into a new pack, repoint their rows and delete the old
/// one. `None` when it was left as it is: a run is in progress, or the pack does not hold what
/// its rows say. Otherwise the new pack's size.
async fn rewrite_pack(
    pass: &Pass<'_>,
    env: &EnvDb,
    pack: &str,
    file: &Path,
    live: &HashMap<String, Holder>,
) -> Result<Option<u64>, BarcaError> {
    let io = |e: std::io::Error| BarcaError::Other(e.to_string());
    let (Some(dir), Some((pack_dir, _))) = (file.parent(), pack.rsplit_once('/')) else {
        return Ok(None);
    };
    let by_offset: HashMap<u64, (&String, packs::Packed<'_>)> = live
        .keys()
        .filter_map(|path| packs::packed(path).map(|range| (range.offset, (path, range))))
        .collect();
    let file_str = file.display().to_string();
    let mut writer = Writer::create(dir).map_err(io)?;
    let new_name = writer
        .path()
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let new_recorded = format!("{pack_dir}/{new_name}");
    let mut moves = Vec::with_capacity(live.len());
    for (entry, at) in packs::entries(file, false).map_err(io)? {
        let Some((path, range)) = by_offset.get(&at) else {
            continue;
        };
        if range.length != entry.length {
            return Ok(None);
        }
        let bytes = packs::Packed {
            pack: &file_str,
            offset: at,
            length: entry.length,
            ext: range.ext,
        }
        .read()
        .map_err(io)?;
        if barca_model::hash::sha256_hex(&bytes) != entry.sha256 {
            return Err(BarcaError::Other(format!(
                "the result at byte {at} does not match its SHA-256"
            )));
        }
        let new_at = writer.append(&entry, &bytes).map_err(io)?;
        moves.push(Move {
            from: (*path).clone(),
            to: packs::range_path(&new_recorded, new_at, entry.length, range.ext),
            run_hash: live.get(*path).and_then(|(hash, _)| hash.clone()),
            base: live
                .get(*path)
                .map(|(_, base)| base.clone())
                .unwrap_or_default(),
            // Nothing is recorded at a place in a pack but by a pass.
            through: i64::MAX,
        });
    }
    // A live row naming a range that is not an entry of the pack: not this pass's to guess.
    if moves.len() != live.len() {
        return Ok(None);
    }
    let new_file = writer.finish().map_err(io)?;
    let new_size = std::fs::metadata(&new_file).map_or(0, |m| m.len());
    crash_point("after-rewrite-written");
    let flags = match repoint(pass, env, &moves.iter().collect::<Vec<_>>()).await {
        Ok(Repointed::Done(flags)) => flags,
        Ok(Repointed::Blocked(_)) => {
            let _ = std::fs::remove_file(&new_file);
            return Ok(None);
        }
        Err(e) => {
            let _ = std::fs::remove_file(&new_file);
            return Err(e);
        }
    };
    crash_point("after-rewrite-repoint");
    if !flags.iter().any(|f| *f) {
        let _ = std::fs::remove_file(&new_file);
        return Ok(None);
    }
    // The old pack goes only when no live row is left in it (one held by a run stays).
    if !delete_dead(env, pack, file).await? {
        return Ok(None);
    }
    Ok(Some(new_size))
}

/// The packs that hold the packed results among `evicted`, as [`named_packs`] gives them.
pub(super) fn packs_of_evictions<'a>(
    evicted: impl IntoIterator<Item = &'a super::Eviction>,
) -> BTreeSet<(String, String)> {
    evicted
        .into_iter()
        .flat_map(|e| &e.rows)
        .filter_map(|(env, recorded)| {
            packs::packed(recorded).map(|range| (env.clone(), range.pack.to_string()))
        })
        .collect()
}

/// The small loose results recorded since the last look, by environment database and asset:
/// what the check after a command keeps in `gc-state.json` to know when an asset is worth a
/// pass, without walking a file.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct LooseCount {
    /// The highest row id counted.
    pub through: i64,
    /// By base node id.
    pub loose: std::collections::BTreeMap<String, u64>,
    /// By base node id, the time (Unix seconds) before which a pass would find nothing to do:
    /// what is loose has not settled. Without it every command after a large run would read the
    /// asset's rows again to learn the same.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub not_before: std::collections::BTreeMap<String, u64>,
}

impl LooseCount {
    /// Count the rows recorded since the last look.
    pub(super) async fn update(&mut self, env: &EnvDb) -> Result<(), BarcaError> {
        let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&env.db_path).await?;
        let (latest, bases) = db::packs::loose_small_since(&conn, self.through, MAX_RESULT_BYTES)
            .await
            .map_err(failed)?;
        // A database with fewer rows than were counted is another database (`state reset`).
        if latest < self.through {
            self.loose.clear();
            self.not_before.clear();
        }
        self.through = latest;
        for base in bases {
            *self.loose.entry(base).or_default() += 1;
        }
        Ok(())
    }

    /// The assets due a pass at `now` (Unix seconds), most loose results first.
    pub(super) fn due(&self, now: u64) -> Vec<String> {
        let mut due: Vec<(&String, &u64)> = self
            .loose
            .iter()
            .filter(|(base, n)| {
                **n >= LOOSE_BEFORE_PASS && self.not_before.get(*base).is_none_or(|at| *at <= now)
            })
            .collect();
        due.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
        due.into_iter().map(|(base, _)| base.clone()).collect()
    }
}

/// What a survey's rows say is loose and packable, by metadata DB: the recount that replaces
/// the counts kept since the last one, so results recorded before packing existed, and counts
/// lost with `gc-state.json`, are found at the next full walk.
pub(super) fn count_survey(
    envs: &[EnvDb],
    rows: &[super::plan::Row],
) -> std::collections::BTreeMap<String, LooseCount> {
    let mut out = std::collections::BTreeMap::new();
    for env in envs.iter().filter(|e| e.local_only) {
        let mut count = LooseCount::default();
        for row in rows.iter().filter(|r| r.env == env.env) {
            count.through = count.through.max(row.id);
            let ext = row.recorded.rsplit_once('.').map(|(_, ext)| ext);
            if row.present
                && row.file.is_some()
                && row.bytes <= MAX_RESULT_BYTES
                && row.node_id.contains('[')
                && matches!(ext, Some("json" | "pkl"))
                && !row.recorded.contains("://")
                && !packs::is_packed(&row.recorded)
            {
                let base = row.node_id.split('[').next().unwrap_or(&row.node_id);
                *count.loose.entry(base.to_string()).or_default() += 1;
            }
        }
        out.insert(env.db_path.clone(), count);
    }
    out
}

/// `barca gc`: pack every eligible result of every environment that keeps its results on this
/// machine only. Under `dry_run`, count what is small enough to be packed instead.
pub(super) async fn pack_everything(
    pass: &Pass<'_>,
    envs: &[EnvDb],
    enabled: bool,
    dry_run: bool,
    report: &mut GcPacks,
) -> Result<(), BarcaError> {
    for env in envs.iter().filter(|e| e.local_only) {
        let counts = recount(env).await?;
        if counts.is_empty() {
            continue;
        }
        if !enabled {
            report.skipped = Some("[cache] pack_small is off".to_string());
            continue;
        }
        if dry_run {
            report.packed_results += counts.values().map(|c| c.0 as usize).sum::<usize>();
            report.packed_bytes += counts.values().map(|c| c.1).sum::<u64>();
            continue;
        }
        let pinned = pinned_except(&pass.project.root, pass.own_pin);
        let elsewhere = super::live_elsewhere(envs, &pinned.run_ids).await;
        if let Some(run) = elsewhere.first() {
            report.skipped = Some(format!("run {run} is in progress"));
            return Ok(());
        }
        let mut bases: Vec<&String> = counts.keys().collect();
        bases.sort();
        for base in bases {
            pack_asset(pass, env, base, report).await?;
            if report.skipped.is_some() || pass.out_of_time() {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// The check after a command: count what was recorded since the last look, and pack the
/// assets that are due, within the pass's deadline.
pub(super) async fn pack_due(
    project: &Project,
    own_pin: Option<u64>,
) -> Result<GcPacks, BarcaError> {
    let mut report = GcPacks::default();
    let envs = super::envs(project);
    let mut state = super::read_state(project).unwrap_or_default();
    let before = state.pack.clone();
    let mut due: Vec<(&EnvDb, String)> = Vec::new();
    for env in envs.iter().filter(|e| e.local_only) {
        match state.pack.get_mut(&env.db_path) {
            Some(count) => count.update(env).await?,
            // The first look at a database counts nothing: what it holds already is counted
            // by the next full walk, a chunk of rows at a time.
            None => {
                let through = db::materializations::max_materialization_id(&env.db_path).await?;
                state.pack.insert(
                    env.db_path.clone(),
                    LooseCount {
                        through,
                        ..Default::default()
                    },
                );
            }
        }
        for base in state.pack[&env.db_path].due(super::now_secs()) {
            due.push((env, base));
        }
    }
    let store = |project: &Project, pack: &std::collections::BTreeMap<String, LooseCount>| {
        // The size check may have written the file since it was read here.
        let mut latest = super::read_state(project).unwrap_or_default();
        latest.pack = pack.clone();
        super::write_state(project, &latest);
    };
    if state.pack != before {
        store(project, &state.pack);
    }
    if due.is_empty() {
        return Ok(report);
    }
    let pinned = pinned_except(&project.root, own_pin);
    if !super::live_elsewhere(&envs, &pinned.run_ids)
        .await
        .is_empty()
        || pinned.unresolved
    {
        return Ok(report);
    }
    let pass = Pass {
        project,
        own_pin,
        settle: barca_model::test_hooks::pack_settle().unwrap_or(SETTLE),
        deadline: within(super::AFTER_COMMAND_BUDGET),
    };
    let mut counts = state.pack.clone();
    for (env, base) in due {
        if pass.out_of_time() || report.skipped.is_some() {
            break;
        }
        let left = pack_asset(&pass, env, &base, &mut report).await?;
        if let Some(count) = counts.get_mut(&env.db_path) {
            match left {
                0 => {
                    count.loose.remove(&base);
                    count.not_before.remove(&base);
                }
                left => {
                    // What is left has not settled (or a run stopped the pass): look again
                    // once it can have. A pass that ran out of time goes on at the next check.
                    if pass.out_of_time() {
                        count.not_before.remove(&base);
                    } else {
                        count
                            .not_before
                            .insert(base.clone(), super::now_secs() + pass.settle.as_secs());
                    }
                    count.loose.insert(base, left as u64);
                }
            }
        }
    }
    store(project, &counts);
    Ok(report)
}

/// The time a pass may take from now, for [`Pass::deadline`].
pub(super) fn within(budget: Duration) -> Option<Instant> {
    Some(Instant::now() + budget)
}
