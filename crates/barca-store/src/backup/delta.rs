//! Page deltas: a backup stored in the store as the SQLite pages that changed since the
//! backup before it (#1160).
//!
//! Local backups stay whole copies. When the previous backup is in the store, the new copy is
//! compared with the previous local copy page by page, and only the pages that differ are
//! uploaded, as `<name>.pages`, with a sidecar whose [`Delta`] names the base. A whole copy is
//! uploaded instead when there is no usable base, when the delta would be more than a share of
//! the database's pages, when the chain from the last whole copy already holds enough deltas,
//! or when the chain's deltas together would outweigh the database ([`Limits`]). The limits
//! are wider for the backup a command ends with than for a checkpoint: a checkpoint's upload
//! runs beside the run, and the command waits for the last one.
//!
//! The `.pages` file, little-endian:
//!
//! ```text
//! b"BARCAPG1"                 magic, 8 bytes
//! page_size    u32            the database's page size
//! page_count   u64            pages in the resulting database (its size / page_size)
//! changed      u64            records that follow
//! changed × { index u64, page_size bytes }   0-based page index, ascending, then the page
//! ```
//!
//! Applying it to a copy of the base writes each page at `index × page_size` and truncates or
//! extends the file to `page_count × page_size`. The sidecar's `digest` identifies the whole resulting database
//! (legacy whole-file SHA-256 or a versioned page-tree root), so a restore checks the end of the chain against it.

use barca_model::BarcaError;
use serde::{Deserialize, Serialize};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

/// When a backup is sent as changed pages and when as a whole copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// A delta is uploaded only when its changed pages are at most this percentage of the
    /// database's pages.
    pub percent: u64,
    /// At most this many deltas follow one whole copy, so a restore applies at most this many.
    pub depth: u32,
    /// The `.pages` files from the last whole copy on, this one included, weigh at most this
    /// many times the database: what a restore downloads beyond the whole copy.
    pub chain_sizes: u64,
}

/// A delta is uploaded by a checkpoint only when its changed pages are at most this
/// percentage of the database's pages; above it, a whole copy costs less than twice as much
/// and starts a new chain. It was 25 up to 0.57: one from-scratch run of 144,761 steps changed
/// 52% of the pages of a 1.9 GB database, and 19 to 32% between two checkpoints, so most
/// backups of a busy run were whole copies (#1272).
pub const MAX_DELTA_PERCENT: u64 = 50;

/// At most this many deltas follow one whole copy at a checkpoint: the next backup after them
/// is whole.
pub const FULL_EVERY: u32 = 20;

impl Limits {
    /// A checkpoint during a run, or a server's routine backup: its upload runs beside the
    /// work, so it is the one that starts a new chain with a whole copy.
    pub const ROUTINE: Self = Self {
        percent: MAX_DELTA_PERCENT,
        depth: FULL_EVERY,
        chain_sizes: 1,
    };

    /// The backup a command ends with, which the command waits for: it sends changed pages
    /// whenever they are smaller than the database by a tenth, on a chain up to twice as long
    /// and twice as heavy, and leaves the whole copy to a checkpoint (#1272).
    pub const LAST: Self = Self {
        percent: 90,
        depth: 2 * FULL_EVERY,
        chain_sizes: 2,
    };

    /// Whether the next backup after `base` (`None`: a whole copy) must be whole, given a
    /// delta of `delta_bytes` against a database of `size` bytes.
    pub fn full_needed(&self, base: Option<&Delta>, delta_bytes: u64, size: u64) -> bool {
        let (depth, chain) = base.map_or((0, 0), |d| (d.depth, d.chain_bytes));
        depth >= self.depth || chain + delta_bytes > size.saturating_mul(self.chain_sizes)
    }
}

const MAGIC: &[u8; 8] = b"BARCAPG1";
const HEADER: u64 = 8 + 4 + 8 + 8;

/// How a backup stored as changed pages is rebuilt, from its sidecar's `delta` object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delta {
    /// The backup these pages apply to (`<name>.db`), a whole copy or another delta.
    pub base: String,
    /// Digest of the base's whole database (legacy SHA-256 or versioned page root).
    pub base_digest: String,
    /// The database's page size, in bytes.
    pub page_size: u32,
    /// Pages in this delta.
    pub pages: u64,
    /// Size of the whole database this delta produces.
    pub size_bytes: u64,
    /// Deltas from the last whole copy to this one, this one included (1 on a whole copy).
    pub depth: u32,
    /// Bytes of the `.pages` files from the last whole copy to this one, this one included.
    pub chain_bytes: u64,
}

/// The page size in a SQLite database header, or `None` for a file that is not one.
pub fn page_size(path: &Path) -> Option<u32> {
    let mut header = [0u8; 100];
    std::fs::File::open(path)
        .ok()?
        .read_exact(&mut header)
        .ok()?;
    if &header[..16] != b"SQLite format 3\0" {
        return None;
    }
    match u16::from_be_bytes([header[16], header[17]]) {
        1 => Some(65536),
        n if n >= 512 && n.is_power_of_two() => Some(u32::from(n)),
        _ => None,
    }
}

/// What [`diff`] wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Written {
    pub page_size: u32,
    pub pages: u64,
    pub size_bytes: u64,
    /// Size of the `.pages` file.
    pub bytes: u64,
}

/// Write to `out` the pages of `new` that differ from `base`, a few pages per [`Differ::step`]
/// so an async caller can yield and stop between steps. [`Differ::finish`] answers `None` (and
/// leaves no `out`) when the changed pages exceed `percent` of `new`'s pages;
/// [`Differ::open`] answers `None` when the two databases have different page sizes or a file
/// is not whole pages. A whole copy is uploaded instead.
pub struct Differ {
    a: std::io::BufReader<std::fs::File>,
    b: std::io::BufReader<std::fs::File>,
    w: std::io::BufWriter<std::fs::File>,
    out: std::path::PathBuf,
    pa: Vec<u8>,
    pb: Vec<u8>,
    page_size: u32,
    page_count: u64,
    base_count: u64,
    limit: u64,
    next: u64,
    changed: u64,
    gave_up: bool,
}

fn failed(e: std::io::Error) -> BarcaError {
    BarcaError::Other(format!("metadata backup delta: {e}"))
}

impl Differ {
    pub fn open(
        base: &Path,
        new: &Path,
        out: &Path,
        percent: u64,
    ) -> Result<Option<Self>, BarcaError> {
        let (Some(ps), Some(base_ps)) = (page_size(new), page_size(base)) else {
            return Ok(None);
        };
        let base_len = std::fs::metadata(base).map_err(failed)?.len();
        let new_len = std::fs::metadata(new).map_err(failed)?.len();
        let page = u64::from(ps);
        if ps != base_ps || new_len % page != 0 || base_len % page != 0 {
            return Ok(None);
        }
        let page_count = new_len / page;
        let reader = |p: &Path| -> Result<_, BarcaError> {
            Ok(std::io::BufReader::with_capacity(
                1 << 20,
                std::fs::File::open(p).map_err(failed)?,
            ))
        };
        let mut w =
            std::io::BufWriter::with_capacity(1 << 20, std::fs::File::create(out).map_err(failed)?);
        w.write_all(MAGIC).map_err(failed)?;
        w.write_all(&ps.to_le_bytes()).map_err(failed)?;
        w.write_all(&page_count.to_le_bytes()).map_err(failed)?;
        w.write_all(&0u64.to_le_bytes()).map_err(failed)?;
        Ok(Some(Self {
            a: reader(base)?,
            b: reader(new)?,
            w,
            out: out.to_path_buf(),
            pa: vec![0u8; ps as usize],
            pb: vec![0u8; ps as usize],
            page_size: ps,
            page_count,
            base_count: base_len / page,
            limit: page_count * percent / 100,
            next: 0,
            changed: 0,
            gave_up: false,
        }))
    }

    /// Compare up to `n` more pages. `true` when there is nothing left to compare.
    pub fn step(&mut self, n: u64) -> Result<bool, BarcaError> {
        let end = self.next.saturating_add(n).min(self.page_count);
        while !self.gave_up && self.next < end {
            let i = self.next;
            self.next += 1;
            self.b.read_exact(&mut self.pb).map_err(failed)?;
            let same = i < self.base_count && {
                self.a.read_exact(&mut self.pa).map_err(failed)?;
                self.pa == self.pb
            };
            if same {
                continue;
            }
            self.changed += 1;
            if self.changed > self.limit {
                self.gave_up = true;
                break;
            }
            self.w.write_all(&i.to_le_bytes()).map_err(failed)?;
            self.w.write_all(&self.pb).map_err(failed)?;
        }
        Ok(self.gave_up || self.next >= self.page_count)
    }

    pub fn finish(self) -> Result<Option<Written>, BarcaError> {
        let out = self.out.clone();
        let result = self.finish_inner();
        if !matches!(result, Ok(Some(_))) {
            let _ = std::fs::remove_file(&out);
        }
        result
    }

    fn finish_inner(mut self) -> Result<Option<Written>, BarcaError> {
        while !self.step(u64::MAX)? {}
        if self.gave_up {
            return Ok(None);
        }
        let mut file = self.w.into_inner().map_err(|e| failed(e.into_error()))?;
        file.seek(SeekFrom::Start(HEADER - 8)).map_err(failed)?;
        file.write_all(&self.changed.to_le_bytes())
            .map_err(failed)?;
        file.sync_all().map_err(failed)?;
        let page = u64::from(self.page_size);
        Ok(Some(Written {
            page_size: self.page_size,
            pages: self.changed,
            size_bytes: self.page_count * page,
            bytes: HEADER + self.changed * (8 + page),
        }))
    }
}

/// Write a delta from the complete changed-page set supplied by a validated snapshot copy.
/// The caller proves coverage against its base; this function never re-compares unchanged
/// pages. Conservative extra pages are allowed. Allocation pages must be included too.
/// The output is private staging: cancellation or I/O failure removes it.
pub fn from_changed(
    new: &Path,
    out: &Path,
    changed: &std::collections::BTreeSet<u64>,
    percent: u64,
    until: barca_model::process::Until<'_>,
) -> Result<Option<Written>, BarcaError> {
    use std::os::unix::fs::FileExt;
    until.check()?;
    let Some(ps) = page_size(new) else {
        return Ok(None);
    };
    let size = std::fs::metadata(new).map_err(failed)?.len();
    let page = u64::from(ps);
    if size == 0 || !size.is_multiple_of(page) {
        return Ok(None);
    }
    let page_count = size / page;
    if page_count >= u64::from(u32::MAX) || changed.iter().any(|&p| p >= page_count) {
        return Ok(None);
    }
    let count = changed.len() as u64;
    if count > page_count.saturating_mul(percent.min(100)) / 100 {
        return Ok(None);
    }
    let source = std::fs::File::open(new).map_err(failed)?;
    let output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(out)
        .map_err(failed)?;
    let result = (|| {
        let mut writer = std::io::BufWriter::new(output);
        writer.write_all(MAGIC).map_err(failed)?;
        writer.write_all(&ps.to_le_bytes()).map_err(failed)?;
        writer
            .write_all(&page_count.to_le_bytes())
            .map_err(failed)?;
        writer.write_all(&count.to_le_bytes()).map_err(failed)?;
        let mut bytes = vec![0; ps as usize];
        for &index in changed {
            until.check()?;
            source
                .read_exact_at(&mut bytes, index * page)
                .map_err(failed)?;
            writer.write_all(&index.to_le_bytes()).map_err(failed)?;
            writer.write_all(&bytes).map_err(failed)?;
        }
        writer.flush().map_err(failed)?;
        writer.get_ref().sync_all().map_err(failed)?;
        until.check()?;
        Ok(Some(Written {
            page_size: ps,
            pages: count,
            size_bytes: size,
            bytes: HEADER + count * (8 + page),
        }))
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(out);
    }
    result
}

/// [`Differ`] in one call, under a checkpoint's limit.
pub fn diff(base: &Path, new: &Path, out: &Path) -> Result<Option<Written>, BarcaError> {
    match Differ::open(base, new, out, MAX_DELTA_PERCENT)? {
        Some(d) => d.finish(),
        None => Ok(None),
    }
}

/// Apply the `.pages` file `pages` to `target`, a copy of its base. `Err` names what is wrong
/// with the file (`target` is then not usable: the caller discards it). `expected` is the
/// sidecar's [`Delta`], which the file must match.
pub fn apply(pages: &Path, target: &Path, expected: &Delta) -> Result<(), String> {
    use std::os::unix::fs::FileExt;
    let io = |e: std::io::Error| e.to_string();
    let len = std::fs::metadata(pages).map_err(io)?.len();
    let mut r = std::io::BufReader::with_capacity(1 << 20, std::fs::File::open(pages).map_err(io)?);
    let mut header = [0u8; HEADER as usize];
    r.read_exact(&mut header)
        .map_err(|_| "the changed-pages file is shorter than its header".to_string())?;
    if &header[..8] != MAGIC {
        return Err("not a barca changed-pages file".into());
    }
    let ps = u32::from_le_bytes(header[8..12].try_into().unwrap());
    let page_count = u64::from_le_bytes(header[12..20].try_into().unwrap());
    let changed = u64::from_le_bytes(header[20..28].try_into().unwrap());
    let page = u64::from(ps);
    if ps != expected.page_size
        || changed != expected.pages
        || page_count.checked_mul(page) != Some(expected.size_bytes)
    {
        return Err("the changed-pages file does not match its sidecar".into());
    }
    if changed
        .checked_mul(8 + page)
        .and_then(|n| n.checked_add(HEADER))
        != Some(len)
    {
        return Err("the changed-pages file is truncated or has extra bytes".into());
    }
    let out = std::fs::OpenOptions::new()
        .write(true)
        .open(target)
        .map_err(io)?;
    let mut buf = vec![0u8; ps as usize];
    let mut last: Option<u64> = None;
    for _ in 0..changed {
        let mut idx = [0u8; 8];
        r.read_exact(&mut idx).map_err(io)?;
        let i = u64::from_le_bytes(idx);
        if i >= page_count || last.is_some_and(|l| i <= l) {
            return Err("the changed-pages file has a page out of order or range".into());
        }
        last = Some(i);
        r.read_exact(&mut buf).map_err(io)?;
        out.write_all_at(&buf, i * page).map_err(io)?;
    }
    out.set_len(expected.size_bytes).map_err(io)?;
    out.sync_all().map_err(io)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db(path: &Path, pages: &[u8], ps: u16) {
        let mut bytes = Vec::new();
        for (i, fill) in pages.iter().enumerate() {
            let mut p = vec![*fill; ps as usize];
            if i == 0 {
                p[..16].copy_from_slice(b"SQLite format 3\0");
                p[16..18].copy_from_slice(&ps.to_be_bytes());
            }
            bytes.extend(p);
        }
        std::fs::write(path, bytes).unwrap();
    }

    fn delta_for(w: &Written) -> Delta {
        Delta {
            base: "b.db".into(),
            base_digest: String::new(),
            page_size: w.page_size,
            pages: w.pages,
            size_bytes: w.size_bytes,
            depth: 1,
            chain_bytes: w.bytes,
        }
    }

    #[test]
    fn proven_changed_pages_rebuild_growth_shrink_and_conservative_extra_pages() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("base");
        let new = dir.path().join("new");
        let out = dir.path().join("out");
        let target = dir.path().join("target");
        db(&base, &[0, 1, 2, 3, 4, 5, 6, 7], 512);
        for (pages, changed) in [
            (vec![0, 1, 22, 3, 4, 5, 6, 7, 8], vec![1, 2, 8]),
            (vec![0, 1, 2, 3], vec![]),
        ] {
            db(&new, &pages, 512);
            let written = from_changed(
                &new,
                &out,
                &changed.into_iter().collect(),
                100,
                barca_model::process::Until::done(),
            )
            .unwrap()
            .unwrap();
            std::fs::copy(&base, &target).unwrap();
            apply(&out, &target, &delta_for(&written)).unwrap();
            assert_eq!(
                std::fs::read(&target).unwrap(),
                std::fs::read(&new).unwrap()
            );
            std::fs::remove_file(&out).unwrap();
        }
        assert!(
            from_changed(
                &new,
                &out,
                &[4].into(),
                100,
                barca_model::process::Until::done()
            )
            .unwrap()
            .is_none()
        );
        assert!(!out.exists());
        assert!(
            from_changed(
                &new,
                &out,
                &[0, 1, 2].into(),
                50,
                barca_model::process::Until::done()
            )
            .unwrap()
            .is_none()
        );
        assert!(!out.exists());
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();
        assert!(matches!(
            from_changed(
                &new,
                &out,
                &[0].into(),
                100,
                barca_model::process::Until::cancelled(&cancel)
            ),
            Err(BarcaError::Cancelled)
        ));
        assert!(!out.exists());
    }

    #[test]
    fn a_delta_carries_only_changed_pages_and_rebuilds_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let (base, new, out, target) = (
            dir.path().join("base"),
            dir.path().join("new"),
            dir.path().join("out"),
            dir.path().join("target"),
        );
        // Grows by two pages, one page changed.
        db(&base, &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], 512);
        db(&new, &[0, 1, 2, 33, 4, 5, 6, 7, 8, 9, 10, 11], 512);
        let w = diff(&base, &new, &out).unwrap().unwrap();
        assert_eq!(w.pages, 3);
        assert_eq!(std::fs::metadata(&out).unwrap().len(), w.bytes);
        std::fs::copy(&base, &target).unwrap();
        apply(&out, &target, &delta_for(&w)).unwrap();
        assert_eq!(
            std::fs::read(&target).unwrap(),
            std::fs::read(&new).unwrap()
        );
        // Shrinks: a vacuumed database.
        db(&new, &[0, 1, 2, 3, 4, 5, 6, 7], 512);
        let w = diff(&base, &new, &out).unwrap().unwrap();
        assert_eq!(w.pages, 0);
        std::fs::copy(&base, &target).unwrap();
        apply(&out, &target, &delta_for(&w)).unwrap();
        assert_eq!(
            std::fs::read(&target).unwrap(),
            std::fs::read(&new).unwrap()
        );
    }

    #[test]
    fn too_many_changes_or_another_page_size_take_a_whole_copy() {
        let dir = tempfile::tempdir().unwrap();
        let (base, new, out) = (
            dir.path().join("base"),
            dir.path().join("new"),
            dir.path().join("out"),
        );
        db(&base, &[0, 1, 2, 3, 4, 5, 6, 7], 512);
        db(&new, &[0, 11, 12, 13, 14, 15, 6, 7], 512);
        assert!(diff(&base, &new, &out).unwrap().is_none());
        assert!(!out.exists());
        // The backup a command ends with still sends them: five pages of eight, not eight.
        let last = Differ::open(&base, &new, &out, Limits::LAST.percent)
            .unwrap()
            .unwrap()
            .finish()
            .unwrap()
            .unwrap();
        assert_eq!(last.pages, 5);
        db(&new, &[1, 11, 12, 13, 14, 15, 16, 17, 18], 512);
        assert!(
            Differ::open(&base, &new, &out, Limits::LAST.percent)
                .unwrap()
                .unwrap()
                .finish()
                .unwrap()
                .is_none(),
            "every page changed: the whole copy"
        );
        db(&new, &[0, 1, 2, 3], 1024);
        assert!(diff(&base, &new, &out).unwrap().is_none());
    }

    #[test]
    fn a_damaged_or_mismatched_delta_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (base, new, out, target) = (
            dir.path().join("base"),
            dir.path().join("new"),
            dir.path().join("out"),
            dir.path().join("target"),
        );
        db(&base, &[0, 1, 2, 3, 4, 5, 6, 7], 512);
        db(&new, &[0, 1, 9, 3, 4, 5, 6, 7], 512);
        let w = diff(&base, &new, &out).unwrap().unwrap();
        std::fs::copy(&base, &target).unwrap();
        let mut other = delta_for(&w);
        other.pages += 1;
        assert!(apply(&out, &target, &other).is_err());
        let bytes = std::fs::read(&out).unwrap();
        std::fs::write(&out, &bytes[..bytes.len() - 1]).unwrap();
        assert!(apply(&out, &target, &delta_for(&w)).is_err());
        std::fs::write(&out, b"garbage").unwrap();
        assert!(apply(&out, &target, &delta_for(&w)).is_err());
    }

    #[test]
    fn the_chain_is_bounded_by_depth_and_bytes() {
        let d = |depth, chain_bytes| Delta {
            base: String::new(),
            base_digest: String::new(),
            page_size: 4096,
            pages: 1,
            size_bytes: 1000,
            depth,
            chain_bytes,
        };
        let routine = Limits::ROUTINE;
        assert!(!routine.full_needed(None, 10, 1000));
        assert!(!routine.full_needed(Some(&d(FULL_EVERY - 1, 100)), 10, 1000));
        assert!(routine.full_needed(Some(&d(FULL_EVERY, 100)), 10, 1000));
        assert!(routine.full_needed(Some(&d(1, 995)), 10, 1000));
        // A command's last backup goes on where a checkpoint would start a new chain.
        let last = Limits::LAST;
        assert!(!last.full_needed(Some(&d(FULL_EVERY, 100)), 10, 1000));
        assert!(!last.full_needed(Some(&d(1, 995)), 10, 1000));
        assert!(last.full_needed(Some(&d(2 * FULL_EVERY, 100)), 10, 1000));
        assert!(last.full_needed(Some(&d(1, 1995)), 10, 1000));
    }
}
