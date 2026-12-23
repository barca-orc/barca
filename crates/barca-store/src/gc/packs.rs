//! The pack pass: `barca gc` and the check after a command move the small results of a
//! partitioned asset out of their own files into pack files (`barca_model::packs`), and give
//! back the space of packs whose results are gone (`docs/engineering/artifact-packs.md`).
//!
//! **What is packed.** A result that is all of: the result of one key of a partitioned asset
//! (its node id has a key); a file under this project's artifact directory (in an environment
//! with a separate artifact store, the local copy of a result whose upload is confirmed: see
//! "With a store"); JSON or pickle; at most [`MAX_RESULT_BYTES`];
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
//! **With a store** ([`super::Packing::Mirror`]). The row of a result records its object in
//! the store, which is not touched: the store keeps one object per result. What is packed is
//! this machine's copy of it (its mirror, a file at the same relative path under the local
//! artifact directory), and the place is recorded in the `mirror_packs` table by store location
//! (`barca_db::db::mirror_packs`), not in the row. A result is packed only once the store
//! holds it: one whose upload is pending keeps its file, which the upload is made from, and the
//! check is made again inside the transaction that records the place. Evicting a packed mirror
//! removes its entry; the result is fetched from the store again as a file.
//!
//! **Giving space back** ([`reclaim`]). Evicting a packed result marks its row `evicted_at` and
//! frees nothing by itself. A pack no live row names is deleted; a pack more than half of which
//! is dead is written again with its live results, under the same three steps.

use super::{EnvDb, Packing, Project, pinned_except};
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
    /// Why results that would be packed were left as files (another run in progress, a pack
    /// that could not be written), or `null`. Also `null` when packing is off.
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
    /// With a store, the (environment, asset) pairs where a walk found a local copy that is
    /// both packed and a file ([`duplicated`]): what a pass that was killed between recording
    /// a place and removing the file left. Their packed results are looked at again; elsewhere
    /// only the results recorded since they were packed are read.
    pub duplicated: BTreeSet<(String, String)>,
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
    /// For the local copy of a result recorded in an artifact store: its store location and
    /// the digest of its bytes. The move is then recorded in `mirror_packs`, and `from` is the
    /// store location itself when the copy was a file.
    mirror: Option<(String, String)>,
}

impl Move {
    /// Record the move; whether anything was changed.
    async fn apply(&self, conn: &libsql::Connection, root: &str) -> Result<bool, libsql::Error> {
        match &self.mirror {
            None => Ok(db::packs::repoint(conn, &self.from, &self.to, self.through).await? > 0),
            Some((store, _)) if packs::is_packed(&self.from) => {
                Ok(db::mirror_packs::repoint(conn, root, store, &self.from, &self.to).await? > 0)
            }
            Some((store, sha256)) => {
                db::mirror_packs::put(conn, root, store, &self.to, sha256, self.through).await
            }
        }
    }

    /// Take a recorded move back: what it named before is still there.
    async fn undo(&self, conn: &libsql::Connection, root: &str) -> Result<(), libsql::Error> {
        match &self.mirror {
            None => db::packs::repoint(conn, &self.to, &self.from, i64::MAX).await?,
            Some((store, _)) if packs::is_packed(&self.from) => {
                db::mirror_packs::repoint(conn, root, store, &self.to, &self.from).await?
            }
            Some((store, _)) => db::mirror_packs::remove_at(conn, root, store, &self.to).await?,
        };
        Ok(())
    }
}

/// What [`repoint`] did.
enum Repointed {
    /// Nothing was changed: a run is in progress.
    Blocked(String),
    /// Nothing was changed: the pack the rows would name is no longer the file that was
    /// written.
    PackGone,
    /// For each move, whether a row was repointed.
    Done(Vec<bool>),
}

/// The pack a batch of moves points at, as it was when its writer finished.
struct Written {
    file: PathBuf,
    identity: (u64, u64),
    len: u64,
}

impl Written {
    fn of(file: PathBuf) -> std::io::Result<Self> {
        let meta = std::fs::symlink_metadata(&file)?;
        Ok(Self {
            identity: identity(&meta),
            len: meta.len(),
            file,
        })
    }

    /// Whether the file is still the one that was written. A pass can be stopped for any length
    /// of time between its rename and its repoint (SIGSTOP, a laptop asleep); meanwhile its
    /// pack is a file no row names, which another `barca gc` deletes as a leftover once it is
    /// [`super::UNREFERENCED_GRACE`] old.
    fn intact(&self) -> bool {
        std::fs::symlink_metadata(&self.file)
            .is_ok_and(|m| m.is_file() && identity(&m) == self.identity && m.len() == self.len)
    }
}

/// A test's stand-in for another process, called with a path.
#[cfg(test)]
pub(super) type Hook = std::cell::RefCell<Option<Box<dyn Fn(&Path)>>>;

#[cfg(test)]
thread_local! {
    /// Called with the pack between its rename and the repoint, and with a loose file between
    /// the repoint and its removal: where a test stands in for another process.
    pub(super) static BEFORE_REPOINT: Hook =
        const { std::cell::RefCell::new(None) };
    pub(super) static BEFORE_UNLINK: Hook =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn hook(slot: &'static std::thread::LocalKey<Hook>, path: &Path) {
    slot.with(|h| {
        if let Some(f) = h.borrow().as_ref() {
            f(path)
        }
    });
}

/// Point the rows of `moves` at their new paths, in one transaction that first checks that
/// nothing else may be reading them: no run of another process in progress in this
/// environment, and no run of this process still planning. A move whose run hash or node a run
/// of this process holds is skipped.
async fn repoint(
    pass: &Pass<'_>,
    env: &EnvDb,
    pack: &Written,
    moves: &[&Move],
) -> Result<Repointed, BarcaError> {
    #[cfg(test)]
    hook(&BEFORE_REPOINT, &pack.file);
    let failed = |e| BarcaError::Db(format!("failed to repoint packed results: {e}"));
    let root = env.mirror_root();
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
        if !pack.intact() {
            return Ok(Repointed::PackGone);
        }
        let mut flags = Vec::with_capacity(moves.len());
        for m in moves {
            let held = pinned.nodes.contains(&m.base)
                || m.run_hash
                    .as_ref()
                    .is_some_and(|h| pinned.run_hashes.contains(h));
            flags.push(!held && m.apply(&conn, &root).await.map_err(failed)?);
        }
        Ok(Repointed::Done(flags))
    })
    .await?;
    // Looked at once more now that rows name it: a pack deleted while the transaction was
    // committing is not named by anything, so the rows go back to what they named before, which
    // is still there (nothing is removed until this returns).
    if let Repointed::Done(flags) = &done
        && !pack.intact()
    {
        db::with_tx(&conn, "BEGIN IMMEDIATE", "pack repoint undone", async {
            for (m, repointed) in moves.iter().zip(flags) {
                if *repointed {
                    m.undo(&conn, &root).await.map_err(failed)?;
                }
            }
            Ok(())
        })
        .await?;
        return Ok(Repointed::PackGone);
    }
    // The rows are durable before a file they named is deleted.
    let _ = std::fs::File::open(format!("{}-wal", env.db_path)).and_then(|f| f.sync_all());
    Ok(done)
}

/// Remove the loose file at `file` if it is still the one that was packed (`packed`, its
/// identity when it was copied). A run computing the same run hash again replaces the file by a
/// rename at any moment, so looking and then unlinking the path could unlink the new file. The
/// file is moved aside first and looked at where nothing replaces it: the one that was packed
/// is removed there, and any other is put back under its name (unless a newer one is there
/// already, which then is the result).
fn remove_packed(file: &Path, packed: (u64, u64)) {
    if !std::fs::symlink_metadata(file).is_ok_and(|m| identity(&m) == packed) {
        return;
    }
    let (Some(dir), Some(name)) = (file.parent(), file.file_name()) else {
        return;
    };
    let aside = dir.join(format!(
        ".{}.packed-{}",
        name.to_string_lossy(),
        std::process::id()
    ));
    #[cfg(test)]
    hook(&BEFORE_UNLINK, file);
    if std::fs::rename(file, &aside).is_err() {
        return;
    }
    if !std::fs::symlink_metadata(&aside).is_ok_and(|m| identity(&m) == packed) {
        // Not the file that was packed: `hard_link` fails when the name is taken again.
        let _ = std::fs::hard_link(&aside, file);
    }
    let _ = std::fs::remove_file(&aside);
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
    /// The file's path as its place in a pack is derived from it: the recorded path, or with a
    /// store the local copy's.
    recorded: String,
    /// With a store: the store location the rows record.
    store: Option<String>,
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

/// How many rows of an asset a pass reads at a time ([`db::packs::Page`]): four packs' worth.
/// A pass after a command packs what its few seconds allow, about a pack; one that read every
/// loose row of the asset first held 200,000 rows to pack 4,096 of them, at every command
/// until the asset was packed (#655).
const PAGE_ROWS: usize = 4 * MAX_PACK_ENTRIES;

#[cfg(test)]
thread_local! {
    /// [`PAGE_ROWS`] for a test, so that an asset of a few keys is read in several pages.
    pub(super) static PAGE_ROWS_IN_TEST: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

fn page_rows() -> usize {
    #[cfg(test)]
    if let Some(rows) = PAGE_ROWS_IN_TEST.with(|rows| rows.get()) {
        return rows;
    }
    PAGE_ROWS
}

/// The rows a pass may pack of the next page of the keys of `base` after the node id `after`,
/// by the path their results are recorded at, and with a store the file each is on this
/// machine; and the node id to read the page after it from, when keys are left.
async fn candidates(
    pass: &Pass<'_>,
    env: &EnvDb,
    base: &str,
    after: Option<&str>,
) -> Result<(Vec<(db::packs::ResultRow, Option<PathBuf>)>, Option<String>), BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(&env.db_path).await?;
    let Some(layout) = env
        .layout
        .as_ref()
        .filter(|_| env.packing == Packing::Mirror)
    else {
        let page = db::packs::loose_page(&conn, base, after, page_rows())
            .await
            .map_err(failed)?;
        let rows = db::packs::loose_results(&conn, base, Some(&page))
            .await
            .map_err(failed)?
            .into_iter()
            .map(|row| (row, None))
            .collect();
        return Ok((rows, page.next));
    };
    db::mirror_packs::ensure(&conn).await.map_err(failed)?;
    let thorough = pass
        .duplicated
        .contains(&(env.env.clone(), base.to_string()));
    let root = env.mirror_root();
    let page = db::mirror_packs::store_page(
        &conn,
        base,
        layout.store_root(),
        !thorough,
        after,
        page_rows(),
    )
    .await
    .map_err(failed)?;
    let rows = db::mirror_packs::store_results(
        &conn,
        &root,
        base,
        layout.store_root(),
        !thorough,
        Some(&page),
    )
    .await
    .map_err(failed)?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let Some(mirror) = layout.local_for(&r.row.path) else {
            continue;
        };
        // Packed since it was last recorded: nothing to do, unless a pass was killed between
        // recording the place and removing the file.
        if r.packed
            .as_ref()
            .is_some_and(|(_, _, through)| *through >= r.row.id)
            && !mirror.is_file()
        {
            continue;
        }
        out.push((r.row, Some(mirror)));
    }
    Ok((out, page.next))
}

/// How many loose results of the keys of `base` after the node id `after` a pass may still
/// pack: what a pass that stopped there left, counted and not read.
async fn loose_after(env: &EnvDb, base: &str, after: &str) -> Result<usize, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(&env.db_path).await?;
    db::packs::count_after(&conn, base, after, &loose_small_filter(env))
        .await
        .map(|n| n as usize)
        .map_err(failed)
}

/// The loose results of the next page of the keys of `base` after `after` that may be packed
/// now, how many more will be once they have settled, and where the page after it starts.
async fn eligible(
    pass: &Pass<'_>,
    env: &EnvDb,
    base: &str,
    after: Option<&str>,
) -> Result<(Vec<Loose>, usize, Option<String>), BarcaError> {
    let (rows, next) = candidates(pass, env, base, after).await?;
    super::rows_held(rows.len());
    let mut by_path: HashMap<&str, Vec<&(db::packs::ResultRow, Option<PathBuf>)>> = HashMap::new();
    for row in &rows {
        by_path.entry(row.0.path.as_str()).or_default().push(row);
    }
    let trees = pass.project.artifact_trees();
    let settled_before = barca_model::time::now_secs_f64() - pass.settle.as_secs_f64();
    let mut out = Vec::new();
    let mut unsettled = 0;
    for (path, rows) in by_path {
        // The newest row at the path is what the file holds.
        let Some((last, mirror)) = rows.iter().max_by_key(|r| r.0.id) else {
            continue;
        };
        let rows = || rows.iter().map(|r| &r.0);
        // With a store the file is the local copy of the recorded object, and the place in the
        // pack is derived from the copy's path.
        let local = match mirror {
            Some(mirror) => mirror.to_string_lossy().into_owned(),
            None => path.to_string(),
        };
        let (Some(run_hash), Some(asset_dir)) = (&last.run_hash, asset_dir_of(&local)) else {
            continue;
        };
        if rows().all(|r| r.evicted)
            || rows().any(|r| r.size_bytes > MAX_RESULT_BYTES)
            || !packable(&last.format, path)
            || run_hash.contains([' ', '\n'])
        {
            continue;
        }
        // A local copy is packed only as the bytes the result is recorded with, under the name
        // a fetch from the store gives it (so that its pack says which object it is a copy of).
        if mirror.is_some()
            && (last.output_hash.is_none() || !named_by_run_hash(Path::new(&local), run_hash))
        {
            continue;
        }
        let Some(file) = pass.project.owned(Path::new(&local)) else {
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
            asset_dir: asset_dir.to_string(),
            store: mirror.as_ref().map(|_| path.to_string()),
            recorded: local,
            file,
            current: rows().any(|r| r.current),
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
    Ok((out, unsettled, next))
}

/// Whether `file` is `<hh>/<run hash><ext>`: where a worker writes a result and where a fetch
/// from the store puts it (`barca_model::packs::loose_path` gives this name back).
fn named_by_run_hash(file: &Path, run_hash: &str) -> bool {
    let stem = file.file_stem().and_then(|s| s.to_str());
    let hh = file
        .parent()
        .and_then(Path::file_name)
        .and_then(|d| d.to_str());
    stem == Some(run_hash) && hh.is_some() && hh == run_hash.get(..2)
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
    // No file of the batch is here (with a store: results this machine never fetched, or a
    // server's rows of what its clients computed): no pack is started for nothing.
    if !batch.iter().any(|loose| loose.file.is_file()) {
        return Ok(None);
    }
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
                from: loose
                    .store
                    .clone()
                    .unwrap_or_else(|| loose.recorded.clone()),
                to: packs::range_path(&pack_recorded, at, entry.length, ext),
                run_hash: Some(loose.run_hash.clone()),
                base: loose.node_base.clone(),
                through: loose.last_id,
                mirror: loose
                    .store
                    .as_ref()
                    .map(|store| (store.clone(), entry.sha256.clone())),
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

/// A point where the crash tests stop the process (`barca_model::test_hooks::pack_crash`),
/// or where a test holds it (`pack_hold`).
fn crash_point(name: &str) {
    if barca_model::test_hooks::pack_crash().is_some_and(|at| at == name) {
        std::process::abort();
    }
    if let Some((at, dir)) = barca_model::test_hooks::pack_hold()
        && at == name
        && std::fs::write(dir.join(format!("{name}.started")), b"").is_ok()
    {
        let until = Instant::now() + Duration::from_secs(60);
        while !dir.join("release").exists() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

/// Pack the eligible loose results of `base`, a page of its keys at a time ([`PAGE_ROWS`]).
/// Returns how many are still loose and will be eligible later (not settled yet, or the pass
/// ran out of time or was stopped by a run): those of the pages it read, and the rows it
/// counted in the keys after them.
pub(super) async fn pack_asset(
    pass: &Pass<'_>,
    env: &EnvDb,
    base: &str,
    report: &mut GcPacks,
) -> Result<usize, BarcaError> {
    let mut left = 0;
    let mut after: Option<String> = None;
    loop {
        // Out of time between pages: the keys not read are counted.
        if pass.out_of_time()
            && let Some(after) = &after
        {
            return Ok(left + loose_after(env, base, after).await?);
        }
        let (loose, unsettled, next) = eligible(pass, env, base, after.as_deref()).await?;
        #[cfg(test)]
        PAGES_READ.with(|pages| pages.set(pages.get() + 1));
        let (page_left, stopped) = pack_page(pass, env, &loose, report).await?;
        left += unsettled + page_left;
        drop(loose);
        let Some(next) = next else {
            return Ok(left);
        };
        if stopped {
            return Ok(left + loose_after(env, base, &next).await?);
        }
        after = Some(next);
    }
}

#[cfg(test)]
thread_local! {
    /// How many pages [`pack_asset`] read on this thread.
    pub(super) static PAGES_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Pack `loose`, the eligible results of one page. Returns how many of them are still loose,
/// and whether the pass is over (a run stopped it: [`GcPacks::skipped`] says why).
async fn pack_page(
    pass: &Pass<'_>,
    env: &EnvDb,
    loose: &[Loose],
    report: &mut GcPacks,
) -> Result<(usize, bool), BarcaError> {
    let io = |e: std::io::Error| BarcaError::Other(format!("failed to write a pack: {e}"));
    let mut left = loose.len();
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
        let written = Written::of(pack.clone()).map_err(io)?;
        let flags = match repoint(pass, env, &written, &moves).await {
            Ok(Repointed::Done(flags)) => flags,
            Ok(Repointed::Blocked(why)) => {
                let _ = std::fs::remove_file(&pack);
                report.skipped = Some(why);
                return Ok((left, true));
            }
            // The files are as they were; the next pass packs them.
            Ok(Repointed::PackGone) => continue,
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
            remove_packed(&c.file, c.identity);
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
    Ok((left, false))
}

/// The rows whose result a pass may pack in `env`, as a filter of `materializations`: the
/// files of an environment without a store, the confirmed uploads of one with a store.
fn loose_small_filter(env: &EnvDb) -> String {
    match (&env.layout, env.packing) {
        (Some(layout), Packing::Mirror) => {
            db::mirror_packs::loose_small_filter(layout.store_root(), MAX_RESULT_BYTES)
        }
        _ => db::packs::loose_small_filter(MAX_RESULT_BYTES),
    }
}

/// The base node ids with a loose result a pass may pack, and how many each has, read from
/// every row of `env` (a chunk at a time): the recount `barca gc` packs from, which also finds
/// results recorded before packing existed.
pub(super) async fn recount(env: &EnvDb) -> Result<HashMap<String, (u64, u64)>, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let rows = super::scan(
        &env.db_path,
        "node_id, COALESCE(artifact_size_bytes, 0)",
        &loose_small_filter(env),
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

/// With a store: the (environment, base node id) pairs of the rows whose local copy is both
/// packed and a file, for [`Pass::duplicated`].
pub(super) fn duplicated(rows: &[super::plan::Row]) -> BTreeSet<(String, String)> {
    rows.iter()
        .filter(|r| {
            r.present
                && r.place.is_some()
                && !packs::is_packed(&r.recorded)
                && r.file
                    .as_ref()
                    .is_some_and(|f| !f.to_str().is_some_and(packs::is_packed))
        })
        .map(|r| {
            let base = r.node_id.split('[').next().unwrap_or(&r.node_id);
            (r.env.clone(), base.to_string())
        })
        .collect()
}

/// The packs the rows of a survey name, as (environment, pack as recorded).
pub(super) fn named_packs(rows: &[super::plan::Row]) -> BTreeSet<(String, String)> {
    rows.iter()
        .filter_map(|r| {
            let range = packs::packed(r.place.as_deref()?)?;
            Some((r.env.clone(), range.pack.to_string()))
        })
        .collect()
}

/// When [`reclaim`] writes a pack again with only its live results.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Rewrite {
    /// Never: another process has a run in progress, and a live result does not move beside it.
    No,
    /// When more than half of the pack is dead: the housekeeping of a pass that is not short
    /// of space.
    HalfDead,
    /// When any of it is dead: a pass that evicted to get under the size limit, for which a
    /// result that is only marked evicted has freed nothing.
    AnyDead,
}

impl Rewrite {
    /// For a pass that is `restricted` by a run elsewhere, or evicting `under_pressure`.
    pub(super) fn when(restricted: bool, under_pressure: bool) -> Self {
        match (restricted, under_pressure) {
            (true, _) => Self::No,
            (false, true) => Self::AnyDead,
            (false, false) => Self::HalfDead,
        }
    }
}

/// Give back the space of `named` packs whose results are gone: delete a pack no live row
/// names, and write a pack again with its live results when `rewrite` says so.
/// `report.reclaimed_bytes` grows by exactly what left the disk.
pub(super) async fn reclaim(
    pass: &Pass<'_>,
    envs: &[EnvDb],
    named: &BTreeSet<(String, String)>,
    rewrite: Rewrite,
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
            .filter_map(|(path, holder)| {
                let range = packs::packed(path)?;
                Some(packs::entry_bytes(
                    holder.run_hash.as_deref().unwrap_or(""),
                    barca_model::artifact_format::format_of(path),
                    range.length,
                ))
            })
            .sum::<u64>()
            + packs::MAGIC.len() as u64;
        let worth = match rewrite {
            Rewrite::No => false,
            Rewrite::HalfDead => live_bytes.saturating_mul(2) < size,
            Rewrite::AnyDead => live_bytes < size,
        };
        if !worth {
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

/// What reads a live range: its run hash and base node id, and for the local copy of a result
/// recorded in a store, the store location and digest `mirror_packs` holds for it.
struct Holder {
    run_hash: Option<String>,
    base: String,
    mirror: Option<(String, String)>,
}

/// The ranges of `pack` something of `env` reads: a live row that names the range, or the
/// packed local copy of a result recorded in a store.
async fn live_ranges(env: &EnvDb, pack: &str) -> Result<HashMap<String, Holder>, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(&env.db_path).await?;
    live_in(&conn, &env.mirror_root(), pack)
        .await
        .map_err(failed)
}

async fn live_in(
    conn: &libsql::Connection,
    root: &str,
    pack: &str,
) -> Result<HashMap<String, Holder>, libsql::Error> {
    let base_of = |node_id: &str| node_id.split('[').next().unwrap_or("").to_string();
    let mut out: HashMap<String, Holder> = db::packs::rows_of_pack(conn, pack)
        .await?
        .into_iter()
        .filter(|r| r.live)
        .map(|r| {
            let holder = Holder {
                base: base_of(&r.node_id),
                run_hash: r.run_hash,
                mirror: None,
            };
            (r.path, holder)
        })
        .collect();
    for m in db::mirror_packs::of_pack(conn, root, pack).await? {
        let Some(node_id) = &m.node_id else {
            continue;
        };
        out.insert(
            m.place,
            Holder {
                base: base_of(node_id),
                run_hash: m.run_hash,
                mirror: Some((m.store_path, m.sha256)),
            },
        );
    }
    Ok(out)
}

/// Delete `file` if, looked at again under the database lock, still nothing reads a range of
/// `pack`. The `mirror_packs` entries left at it (dead: their results were recorded again or
/// are gone) are forgotten with it.
async fn delete_dead(env: &EnvDb, pack: &str, file: &Path) -> Result<bool, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(&env.db_path).await?;
    let root = env.mirror_root();
    if !live_in(&conn, &root, pack)
        .await
        .map_err(failed)?
        .is_empty()
    {
        return Ok(false);
    }
    if std::fs::remove_file(file).is_err() {
        return Ok(false);
    }
    for dead in db::mirror_packs::of_pack(&conn, &root, pack)
        .await
        .map_err(failed)?
    {
        db::mirror_packs::remove_at(&conn, &root, &dead.store_path, &dead.place)
            .await
            .map_err(failed)?;
    }
    Ok(true)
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
            run_hash: live.get(*path).and_then(|h| h.run_hash.clone()),
            base: live.get(*path).map(|h| h.base.clone()).unwrap_or_default(),
            // Nothing is recorded at a place in a pack but by a pass.
            through: i64::MAX,
            mirror: live.get(*path).and_then(|h| h.mirror.clone()),
        });
    }
    // A live row naming a range that is not an entry of the pack: not this pass's to guess.
    if moves.len() != live.len() {
        return Ok(None);
    }
    let new_file = writer.finish().map_err(io)?;
    let new_size = std::fs::metadata(&new_file).map_or(0, |m| m.len());
    crash_point("after-rewrite-written");
    let written = Written::of(new_file.clone()).map_err(io)?;
    let flags = match repoint(pass, env, &written, &moves.iter().collect::<Vec<_>>()).await {
        Ok(Repointed::Done(flags)) => flags,
        Ok(Repointed::Blocked(_)) => {
            let _ = std::fs::remove_file(&new_file);
            return Ok(None);
        }
        Ok(Repointed::PackGone) => return Ok(None),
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
        .flat_map(|e| &e.places)
        .filter_map(|(env, place)| {
            packs::packed(place).map(|range| (env.clone(), range.pack.to_string()))
        })
        .collect()
}

/// The bytes of the evictions that deleted a file: all but the packed results, whose eviction
/// marks a row and leaves the bytes in their pack until [`reclaim`] ([`GcPacks::reclaimed_bytes`]).
pub(super) fn loose_bytes(evicted: &[super::Eviction]) -> u64 {
    evicted
        .iter()
        .filter(|e| !e.path.to_str().is_some_and(packs::is_packed))
        .map(|e| e.bytes)
        .sum()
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
        let counted = match (&env.layout, env.packing) {
            (Some(layout), Packing::Mirror) => {
                db::mirror_packs::ensure(&conn).await.map_err(failed)?;
                db::mirror_packs::loose_small_since(
                    &conn,
                    self.through,
                    layout.store_root(),
                    MAX_RESULT_BYTES,
                )
                .await
            }
            _ => db::packs::loose_small_since(&conn, self.through, MAX_RESULT_BYTES).await,
        };
        let (latest, bases) = counted.map_err(failed)?;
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
    for env in envs.iter().filter(|e| e.packing != Packing::No) {
        let mut count = SurveyCount::of(env);
        for row in rows.iter().filter(|r| r.env == env.env) {
            count.add(row);
        }
        out.insert(env.db_path.clone(), count.count);
    }
    out
}

/// [`count_survey`] for one environment, a row at a time: a check that finds `.barca/` under
/// its limit counts the rows as it reads them and keeps none (#655).
pub(super) struct SurveyCount {
    packing: Packing,
    pub(super) count: LooseCount,
}

impl SurveyCount {
    pub(super) fn of(env: &EnvDb) -> Self {
        Self {
            packing: env.packing,
            count: LooseCount::default(),
        }
    }

    /// Count `row`, a row of this environment.
    pub(super) fn add(&mut self, row: &super::plan::Row) {
        let count = &mut self.count;
        count.through = count.through.max(row.id);
        let ext = row.recorded.rsplit_once('.').map(|(_, ext)| ext);
        // A file of this machine; with a store, the local copy of a confirmed upload.
        let packable = match self.packing {
            Packing::Mirror => row.store_held,
            _ => !row.recorded.contains("://"),
        };
        if row.present
            && row.file.is_some()
            && row.bytes <= MAX_RESULT_BYTES
            && row.node_id.contains('[')
            && matches!(ext, Some("json" | "pkl"))
            && packable
            && row.place.is_none()
        {
            let base = row.node_id.split('[').next().unwrap_or(&row.node_id);
            *count.loose.entry(base.to_string()).or_default() += 1;
        }
    }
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
    // Off (the default), nothing is read for it: no row, no file.
    if !enabled {
        return Ok(());
    }
    for env in envs.iter().filter(|e| e.packing != Packing::No) {
        let mut counts = recount(env).await?;
        // What a killed pass left is packed already by the rows' account: looked at as well.
        if !dry_run {
            for (_, base) in pass.duplicated.iter().filter(|(e, _)| *e == env.env) {
                counts.entry(base.clone()).or_default();
            }
        }
        if counts.is_empty() {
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
        // An asset whose pack cannot be written (a full disk, a directory that cannot be
        // written to) stays as files, with one warning for the pass: `barca gc` goes on to the
        // other assets and to evicting, which is what frees space.
        let mut failed: Option<String> = None;
        for base in bases {
            if let Err(e) = pack_asset(pass, env, base, report).await {
                if failed.is_none() {
                    barca_model::errln!(
                        "[barca] warning: could not pack the small results of {base}: {e}; \
                         left as files"
                    );
                }
                failed.get_or_insert(e.to_string());
                continue;
            }
            if report.skipped.is_some() || pass.out_of_time() {
                return Ok(());
            }
        }
        if report.skipped.is_none() {
            report.skipped = failed;
        }
    }
    Ok(())
}

/// How many rows a look may run ahead of what `gc-state.json` records before the file is
/// written for that alone: a command that recorded nothing packable rewrites nothing.
const THROUGH_SLACK: i64 = 1000;

/// The check after a command, for the command's own environment: count what was recorded since
/// the last look, and pack the assets that are due, within the pass's deadline.
pub(super) async fn pack_due(
    project: &Project,
    env: &EnvDb,
    own_pin: Option<u64>,
) -> Result<GcPacks, BarcaError> {
    let mut report = GcPacks::default();
    if env.packing == Packing::No {
        return Ok(report);
    }
    // No database yet (`barca serve`'s checkpoint before its first run, where `.barca/` holds
    // only the socket): nothing to count, and opening it here would create an empty file,
    // which the first run then refuses as a damaged database.
    if !Path::new(&env.db_path).is_file() || db::empty_file(&env.db_path) {
        return Ok(report);
    }
    let state = super::read_state(project).unwrap_or_default();
    let before = state.pack.get(&env.db_path).cloned();
    let mut count = match &before {
        Some(count) => {
            let mut count = count.clone();
            count.update(env).await?;
            count
        }
        // The first look at a database counts nothing: what it holds already is counted by
        // the next full walk, a chunk of rows at a time.
        None => LooseCount {
            through: db::materializations::max_materialization_id(&env.db_path).await?,
            ..Default::default()
        },
    };
    let store = |project: &Project, count: &LooseCount| {
        // The size check may have written the file since it was read here.
        let mut latest = super::read_state(project).unwrap_or_default();
        latest.pack.insert(env.db_path.clone(), count.clone());
        super::write_state(project, &latest);
    };
    let due = count.due(super::now_secs());
    let moved = before.as_ref().is_none_or(|b| {
        b.loose != count.loose
            || b.not_before != count.not_before
            || count.through < b.through
            || count.through - b.through >= THROUGH_SLACK
    });
    if due.is_empty() {
        if moved {
            store(project, &count);
        }
        return Ok(report);
    }
    let pinned = pinned_except(&project.root, own_pin);
    if pinned.unresolved
        || !super::live_elsewhere(std::slice::from_ref(env), &pinned.run_ids)
            .await
            .is_empty()
    {
        if moved {
            store(project, &count);
        }
        return Ok(report);
    }
    let pass = Pass {
        project,
        own_pin,
        settle: barca_model::test_hooks::pack_settle().unwrap_or(SETTLE),
        deadline: within(super::AFTER_COMMAND_BUDGET),
        duplicated: BTreeSet::new(),
    };
    for base in due {
        if pass.out_of_time() || report.skipped.is_some() {
            break;
        }
        let left = match pack_asset(&pass, env, &base, &mut report).await {
            Ok(left) => left,
            // Kept as counted, and not tried again at every command.
            Err(e) => {
                count
                    .not_before
                    .insert(base, super::now_secs() + SETTLE.as_secs());
                store(project, &count);
                return Err(e);
            }
        };
        match left {
            0 => {
                count.loose.remove(&base);
                count.not_before.remove(&base);
            }
            left => {
                // What is left has not settled (or a run stopped the pass): look again once
                // it can have. A pass that ran out of time goes on at the next check.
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
    store(project, &count);
    Ok(report)
}

/// The time a pass may take from now, for [`Pass::deadline`].
pub(super) fn within(budget: Duration) -> Option<Instant> {
    Some(Instant::now() + budget)
}
