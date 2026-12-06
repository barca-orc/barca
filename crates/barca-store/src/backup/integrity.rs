//! A versioned page checksum for incremental metadata backups.
//!
//! A SHA-256 of a whole file cannot be updated from arbitrary changed pages. This index
//! instead hashes each page, then groups 128 hashes into a 4 KiB block at each level. A
//! changed page rewrites one hash and at most one block per level, never the unchanged
//! database pages. The root includes the page size and page count. A restore independently
//! rebuilds the root from the restored bytes; this local index is only an optimization.
//!
//! The caller must supply every changed page, including pages newly allocated by SQLite,
//! from a proven committed snapshot. A missing or interrupted index is not that evidence:
//! it forces a full backup. Index publication is separate from backup publication, so the
//! caller must also bind the index root to the backup it was built for.

use barca_model::process::Until;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const FANOUT: u64 = 128;
const BLOCK: u64 = FANOUT * 32;
const PREFIX: &str = "sha256-pages-v1:";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Index {
    page_size: u32,
    pages: u64,
    root: [u8; 32],
}

/// Count physical database and hash-index reads rather than inferring a bound from timing.
#[derive(Default, Debug)]
pub(super) struct Work {
    pub database_bytes: u64,
    pub index_bytes: u64,
}

fn invalid(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

fn check(until: Until<'_>) -> io::Result<()> {
    until
        .check()
        .map_err(|_| io::Error::new(io::ErrorKind::Interrupted, "backup checksum cancelled"))
}

fn level_file(dir: &Path, level: u32) -> PathBuf {
    dir.join(format!("level-{level}"))
}

fn dimensions(size: u64, page_size: u32) -> io::Result<u64> {
    if !(512..=65536).contains(&page_size)
        || !page_size.is_power_of_two()
        || size == 0
        || !size.is_multiple_of(u64::from(page_size))
    {
        return Err(invalid("backup checksum requires whole SQLite pages"));
    }
    let pages = size / u64::from(page_size);
    if pages >= u64::from(u32::MAX) {
        return Err(invalid("backup exceeds SQLite's page-number space"));
    }
    Ok(pages)
}

fn height(mut nodes: u64) -> u32 {
    let mut level = 0;
    while nodes > FANOUT {
        nodes = nodes.div_ceil(FANOUT);
        level += 1;
    }
    level
}

fn nodes(pages: u64, level: u32) -> u64 {
    pages.div_ceil(FANOUT.pow(level))
}

fn hash(domain: &[u8], number: u64, bytes: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update(number.to_le_bytes());
    hash.update(bytes);
    hash.finalize().into()
}

fn block_hash(level: u32, number: u64, bytes: &[u8]) -> [u8; 32] {
    let mut domain = b"barca backup checksum node v1\0".to_vec();
    domain.extend_from_slice(&level.to_le_bytes());
    hash(&domain, number, bytes)
}

fn read_at(file: &mut File, offset: u64, bytes: &mut [u8]) -> io::Result<()> {
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(bytes)
}

fn write_at(file: &mut File, offset: u64, bytes: &[u8]) -> io::Result<()> {
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(bytes)
}

fn writable(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
}

impl Index {
    pub fn open(dir: &Path) -> io::Result<Self> {
        if dir.join("dirty").exists() {
            return Err(invalid("backup checksum index was interrupted"));
        }
        let index: Self = serde_json::from_slice(&fs::read(dir.join("index.json"))?)
            .map_err(|_| invalid("invalid backup checksum index"))?;
        dimensions(
            index
                .pages
                .checked_mul(u64::from(index.page_size))
                .ok_or_else(|| invalid("invalid backup checksum size"))?,
            index.page_size,
        )?;
        for level in 0..=height(index.pages) {
            let expected = nodes(index.pages, level).div_ceil(FANOUT) * BLOCK;
            if fs::metadata(level_file(dir, level))?.len() != expected {
                return Err(invalid("backup checksum index has the wrong size"));
            }
        }
        let mut work = Work::default();
        index.verify_blocks(
            dir,
            height(index.pages),
            &BTreeSet::from([0]),
            &mut work,
            Until::done(),
        )?;
        Ok(index)
    }

    pub fn digest(&self) -> String {
        let mut definition = Vec::from(self.page_size.to_le_bytes());
        definition.extend_from_slice(&self.root);
        let root = hash(b"barca backup checksum root v1\0", self.pages, &definition);
        format!("{PREFIX}{}", barca_model::hash::hex(&root))
    }

    /// Build the initial index with one database pass. Later updates read only changed pages.
    #[cfg(test)]
    pub fn build(db: &Path, dir: &Path, page_size: u32) -> io::Result<(Self, Work)> {
        Self::build_until(db, dir, page_size, Until::done())
    }

    pub fn build_until(
        db: &Path,
        dir: &Path,
        page_size: u32,
        until: Until<'_>,
    ) -> io::Result<(Self, Work)> {
        check(until)?;
        let pages = dimensions(fs::metadata(db)?.len(), page_size)?;
        fs::create_dir_all(dir)?;
        fs::write(dir.join("dirty"), b"building")?;
        let mut source = File::open(db)?;
        let mut leaf = File::create(level_file(dir, 0))?;
        let mut bytes = vec![0; page_size as usize];
        for page in 0..pages {
            check(until)?;
            source.read_exact(&mut bytes)?;
            leaf.write_all(&hash(b"barca backup checksum page v1\0", page, &bytes))?;
        }
        leaf.set_len(pages.div_ceil(FANOUT) * BLOCK)?;
        drop(leaf);
        let mut work = Work {
            database_bytes: pages * u64::from(page_size),
            index_bytes: 0,
        };
        let mut index = Self {
            page_size,
            pages,
            root: [0; 32],
        };
        index.rehash(
            dir,
            (0..pages.div_ceil(FANOUT)).collect(),
            0,
            &mut work,
            until,
        )?;
        check(until)?;
        index.publish(dir)?;
        Ok((index, work))
    }

    /// Verify each affected old block up to the recorded root before trusting its siblings.
    /// Corruption elsewhere does not enter a new root: its recorded parent hash is reused.
    fn verify_blocks(
        &self,
        dir: &Path,
        mut level: u32,
        blocks: &BTreeSet<u64>,
        work: &mut Work,
        until: Until<'_>,
    ) -> io::Result<()> {
        let mut blocks = blocks.clone();
        let top = height(self.pages);
        while level <= top {
            let count = nodes(self.pages, level).div_ceil(FANOUT);
            let mut current = File::open(level_file(dir, level))?;
            let mut parent = if level < top {
                Some(File::open(level_file(dir, level + 1))?)
            } else {
                None
            };
            for &block in blocks.iter().filter(|&&b| b < count) {
                check(until)?;
                let mut bytes = [0; BLOCK as usize];
                read_at(&mut current, block * BLOCK, &mut bytes)?;
                work.index_bytes += BLOCK;
                let got = block_hash(level, block, &bytes);
                let want = if let Some(parent) = &mut parent {
                    let mut want = [0; 32];
                    read_at(parent, block * 32, &mut want)?;
                    work.index_bytes += 32;
                    want
                } else {
                    self.root
                };
                if got != want {
                    return Err(invalid("backup checksum index does not match its root"));
                }
            }
            blocks = blocks.into_iter().map(|b| b / FANOUT).collect();
            level += 1;
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn update(&mut self, db: &Path, dir: &Path, changed: &BTreeSet<u64>) -> io::Result<Work> {
        self.update_until(db, dir, changed, Until::done())
    }

    pub fn update_until(
        &mut self,
        db: &Path,
        dir: &Path,
        changed: &BTreeSet<u64>,
        until: Until<'_>,
    ) -> io::Result<Work> {
        check(until)?;
        let pages = dimensions(fs::metadata(db)?.len(), self.page_size)?;
        let mut changed: BTreeSet<_> = changed.iter().copied().filter(|&p| p < pages).collect();
        changed.extend(self.pages..pages);
        let mut blocks: BTreeSet<_> = changed.iter().map(|p| p / FANOUT).collect();
        // Growth and truncation also change the padding and the shape of the last branch.
        blocks.insert((self.pages - 1) / FANOUT);
        blocks.insert((pages - 1) / FANOUT);
        let mut work = Work::default();
        self.verify_blocks(dir, 0, &blocks, &mut work, until)?;
        // Invalidate before modifying anything. On any error the caller must rebuild, never
        // reuse a partially updated index as evidence for a later backup.
        fs::write(dir.join("dirty"), b"updating")?;
        let mut source = File::open(db)?;
        let mut leaf = writable(&level_file(dir, 0))?;
        leaf.set_len(pages.div_ceil(FANOUT) * BLOCK)?;
        let mut bytes = vec![0; self.page_size as usize];
        for page in changed {
            check(until)?;
            read_at(&mut source, page * u64::from(self.page_size), &mut bytes)?;
            work.database_bytes += u64::from(self.page_size);
            write_at(
                &mut leaf,
                page * 32,
                &hash(b"barca backup checksum page v1\0", page, &bytes),
            )?;
        }
        let padding = pages.div_ceil(FANOUT) * BLOCK - pages * 32;
        write_at(&mut leaf, pages * 32, &vec![0; padding as usize])?;
        drop(leaf);
        let old_height = height(self.pages);
        self.pages = pages;
        self.rehash(dir, blocks, old_height, &mut work, until)?;
        check(until)?;
        self.publish(dir)?;
        Ok(work)
    }

    fn rehash(
        &mut self,
        dir: &Path,
        mut blocks: BTreeSet<u64>,
        old_height: u32,
        work: &mut Work,
        until: Until<'_>,
    ) -> io::Result<()> {
        let top = height(self.pages);
        for level in 0..=top {
            let count = nodes(self.pages, level);
            let groups = count.div_ceil(FANOUT);
            let mut current = writable(&level_file(dir, level))?;
            current.set_len(groups * BLOCK)?;
            let padding = groups * BLOCK - count * 32;
            write_at(&mut current, count * 32, &vec![0; padding as usize])?;
            let mut parent = if level < top {
                Some(writable(&level_file(dir, level + 1))?)
            } else {
                None
            };
            for &block in blocks.iter().filter(|&&b| b < groups) {
                check(until)?;
                let mut bytes = [0; BLOCK as usize];
                read_at(&mut current, block * BLOCK, &mut bytes)?;
                work.index_bytes += BLOCK;
                let value = block_hash(level, block, &bytes);
                if let Some(parent) = &mut parent {
                    write_at(parent, block * 32, &value)?;
                } else {
                    self.root = value;
                }
            }
            current.sync_data()?;
            blocks = blocks.into_iter().map(|b| b / FANOUT).collect();
            // A smaller tree can expose a different root even if only deleted blocks were
            // dirty at a lower level.
            blocks.insert((count - 1) / FANOUT / FANOUT);
        }
        for level in top + 1..=old_height {
            match fs::remove_file(level_file(dir, level)) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn publish(&self, dir: &Path) -> io::Result<()> {
        let state = serde_json::to_vec(self).map_err(io::Error::other)?;
        let mut file = File::create(dir.join("index.tmp"))?;
        file.write_all(&state)?;
        file.sync_all()?;
        fs::rename(dir.join("index.tmp"), dir.join("index.json"))?;
        File::open(dir)?.sync_all()?;
        fs::remove_file(dir.join("dirty"))?;
        File::open(dir)?.sync_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn database(dir: &Path, pages: u64) -> PathBuf {
        let path = dir.join("db");
        let mut file = File::create(&path).unwrap();
        for page in 0..pages {
            let mut bytes = [0; 512];
            bytes[..8].copy_from_slice(&page.to_le_bytes());
            file.write_all(&bytes).unwrap();
        }
        path
    }

    fn rebuilt(db: &Path) -> Index {
        let dir = tempfile::tempdir().unwrap();
        Index::build(db, dir.path(), 512).unwrap().0
    }

    #[test]
    fn updating_growing_and_truncating_matches_a_full_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path(), 127);
        let cache = dir.path().join("index");
        let (mut index, _) = Index::build(&db, &cache, 512).unwrap();
        for pages in [129, 17000, 17001, 1000, 128, 1, 200] {
            let mut file = writable(&db).unwrap();
            file.set_len(pages * 512).unwrap();
            write_at(&mut file, 0, &[pages as u8; 512]).unwrap();
            let changed = BTreeSet::from([0]);
            index.update(&db, &cache, &changed).unwrap();
            assert_eq!(index, rebuilt(&db), "{pages} pages");
            assert_eq!(index.digest(), rebuilt(&db).digest());
            assert!(index.digest().starts_with(PREFIX));
            assert_eq!(Index::open(&cache).unwrap(), index);
        }
    }

    #[test]
    fn a_changed_page_reads_no_unchanged_database_pages() {
        let mut index_reads = Vec::new();
        for pages in [20000, 40000] {
            let dir = tempfile::tempdir().unwrap();
            let db = database(dir.path(), pages);
            let cache = dir.path().join("index");
            let (mut index, _) = Index::build(&db, &cache, 512).unwrap();
            let mut file = writable(&db).unwrap();
            write_at(&mut file, 512, &[42; 512]).unwrap();
            let work = index.update(&db, &cache, &BTreeSet::from([1])).unwrap();
            assert_eq!(work.database_bytes, 512);
            assert_eq!(index, rebuilt(&db));
            index_reads.push(work.index_bytes);
        }
        assert_eq!(index_reads[0], index_reads[1]);
        assert!(index_reads[0] < 100000);
    }

    #[test]
    fn cancelled_checksum_work_preserves_the_last_published_index() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path(), 1000);
        let cache = dir.path().join("index");
        let (mut index, _) = Index::build(&db, &cache, 512).unwrap();
        let before = index.clone();
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();
        let until = Until::cancelled(&cancel);
        assert_eq!(
            index
                .update_until(&db, &cache, &BTreeSet::from([0]), until)
                .unwrap_err()
                .kind(),
            io::ErrorKind::Interrupted
        );
        assert_eq!(Index::open(&cache).unwrap(), before);
        let new_cache = dir.path().join("cancelled-index");
        assert_eq!(
            Index::build_until(&db, &new_cache, 512, until)
                .unwrap_err()
                .kind(),
            io::ErrorKind::Interrupted
        );
        assert!(!new_cache.exists());
    }

    #[test]
    fn corrupt_or_interrupted_evidence_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path(), 1000);
        let cache = dir.path().join("index");
        let (mut index, _) = Index::build(&db, &cache, 512).unwrap();
        let mut leaf = writable(&level_file(&cache, 0)).unwrap();
        write_at(&mut leaf, 0, &[42; 32]).unwrap();
        assert!(index.update(&db, &cache, &BTreeSet::from([0])).is_err());
        fs::write(cache.join("dirty"), b"interrupted").unwrap();
        assert!(Index::open(&cache).is_err());
    }
}
