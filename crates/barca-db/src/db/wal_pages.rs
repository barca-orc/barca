//! Committed-page evidence for an incremental backup; never a replacement SQLite reader.
//!
//! The caller must hold SQLite's writer lock while reading frames. `mxFrame`, obtained from
//! the two matching, checksummed WAL-index headers, is the exact committed boundary: a valid
//! looking frame beyond it must not enter a backup. Main database and WAL-index descriptors
//! use `held_file`, because closing a second descriptor of a POSIX-locked inode can release
//! SQLite's locks held by this process.
//!
//! Sources: https://www.sqlite.org/walformat.html and
//! https://www.sqlite.org/fileformat2.html#walformat . Unknown formats, changed salts, missing
//! committed frames and invalid checksums refuse the fast path rather than guessing.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;

const VERSION: u32 = 3_007_000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Position {
    pub page_size: u32,
    pub frames: u32,
    pub pages: u32,
    pub salt: [u8; 8],
    pub checksum: [u32; 2],
    pub big_endian: bool,
    pub backfilled: u32,
}

#[derive(Debug)]
pub(super) struct Changed {
    /// Zero-based page index to the offset of its latest committed body in the WAL.
    pub pages: BTreeMap<u32, u64>,
    pub read_bytes: u64,
}

fn invalid(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

fn be(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes[..4].try_into().expect("four-byte field"))
}

fn native(bytes: &[u8]) -> u32 {
    u32::from_ne_bytes(bytes[..4].try_into().expect("four-byte field"))
}

fn checksum(bytes: &[u8], big_endian: bool, mut sum: [u32; 2]) -> [u32; 2] {
    for pair in bytes.as_chunks::<8>().0 {
        let word = |bytes: &[u8]| {
            if big_endian {
                be(bytes)
            } else {
                u32::from_le_bytes(bytes[..4].try_into().expect("four-byte field"))
            }
        };
        sum[0] = sum[0].wrapping_add(word(pair)).wrapping_add(sum[1]);
        sum[1] = sum[1].wrapping_add(word(&pair[4..])).wrapping_add(sum[0]);
    }
    sum
}

fn read(file: &File, bytes: &mut [u8], offset: u64) -> io::Result<()> {
    file.read_exact_at(bytes, offset)
}

impl Position {
    /// Read under a writer lock, or compare before/after pinning a SQLite read transaction.
    /// A matching pair in the latter case binds the transaction to this committed boundary.
    pub fn read(db: &Path) -> io::Result<Option<Self>> {
        let shm = match super::held_file(&db.with_file_name(format!(
                "{}-shm",
                db.file_name()
                    .ok_or_else(|| invalid("missing database filename"))?
                    .to_string_lossy()
            ))) {
            Ok(shm) => shm,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut header = [0; 100];
        read(&shm, &mut header, 0)?;
        if header[..48] != header[48..96]
            || native(&header) != VERSION
            || header[12] != 1
            || checksum(&header[..40], cfg!(target_endian = "big"), [0, 0])
                != [native(&header[40..]), native(&header[44..])]
        {
            return Err(invalid("WAL index has no stable committed header"));
        }
        let frames = native(&header[16..]);
        if frames == 0 {
            return Ok(None);
        }
        let size = u16::from_ne_bytes(header[14..16].try_into().expect("page-size field"));
        let page_size = if size == 1 { 65536 } else { u32::from(size) };
        let pages = native(&header[20..]);
        if !(512..=65536).contains(&page_size)
            || !page_size.is_power_of_two()
            || pages == 0
            || pages == u32::MAX
            || header[13] > 1
        {
            return Err(invalid("invalid WAL index geometry"));
        }
        Ok(Some(Self {
            page_size,
            frames,
            pages,
            salt: header[32..40].try_into().expect("salt field"),
            checksum: [native(&header[24..]), native(&header[28..])],
            big_endian: header[13] == 1,
            backfilled: native(&header[96..]),
        }))
    }

    pub fn same_commit(&self, other: &Self) -> bool {
        self.page_size == other.page_size
            && self.frames == other.frames
            && self.pages == other.pages
            && self.salt == other.salt
            && self.checksum == other.checksum
            && self.big_endian == other.big_endian
    }

    /// Validate and collect only frames after `base`. The caller proves that `base` is the
    /// snapshot in its backup and that intervening main-file changes have not escaped WAL
    /// evidence. For a new WAL generation it must prove the main file still equals the base
    /// snapshot and explicitly pass `None` here.
    #[cfg(test)]
    pub fn changed(&self, wal: &Path, base: Option<&Self>) -> io::Result<Changed> {
        self.changed_until(wal, base, barca_model::process::Until::done())
    }

    pub fn changed_until(
        &self,
        wal: &Path,
        base: Option<&Self>,
        until: barca_model::process::Until<'_>,
    ) -> io::Result<Changed> {
        until
            .check()
            .map_err(|_| io::Error::new(io::ErrorKind::Interrupted, "backup cancelled"))?;
        let file = File::open(wal)?;
        let mut header = [0; 32];
        read(&file, &mut header, 0)?;
        let magic = be(&header);
        if !matches!(magic, 0x377f0682 | 0x377f0683)
            || be(&header[4..]) != VERSION
            || be(&header[8..]) != self.page_size
            || header[16..24] != self.salt
            || (magic & 1 != 0) != self.big_endian
        {
            return Err(invalid("WAL generation does not match its committed index"));
        }
        let initial = checksum(&header[..24], self.big_endian, [0, 0]);
        if initial != [be(&header[24..]), be(&header[28..])] {
            return Err(invalid("invalid WAL header checksum"));
        }
        let frame_size = u64::from(self.page_size) + 24;
        let mut work = 32;
        let (start, mut sum) = if let Some(base) = base {
            if base.frames == 0
                || base.pages == 0
                || base.salt != self.salt
                || base.page_size != self.page_size
                || base.big_endian != self.big_endian
                || base.frames > self.frames
            {
                return Err(invalid("backup WAL prefix is no longer present"));
            }
            let mut prefix = [0; 24];
            read(
                &file,
                &mut prefix,
                32 + u64::from(base.frames - 1) * frame_size,
            )?;
            work += 24;
            if prefix[8..16] != self.salt
                || be(&prefix[4..]) != base.pages
                || [be(&prefix[16..]), be(&prefix[20..])] != base.checksum
            {
                return Err(invalid("backup WAL prefix was replaced"));
            }
            (base.frames, base.checksum)
        } else {
            (0, initial)
        };
        let mut pages = BTreeMap::new();
        let mut body = vec![0; self.page_size as usize];
        for frame in start..self.frames {
            until
                .check()
                .map_err(|_| io::Error::new(io::ErrorKind::Interrupted, "backup cancelled"))?;
            let offset = 32 + u64::from(frame) * frame_size;
            let mut entry = [0; 24];
            read(&file, &mut entry, offset)?;
            read(&file, &mut body, offset + 24)?;
            work += frame_size;
            if entry[8..16] != self.salt || be(&entry) == 0 || be(&entry) == u32::MAX {
                return Err(invalid("invalid committed WAL frame"));
            }
            sum = checksum(&entry[..8], self.big_endian, sum);
            sum = checksum(&body, self.big_endian, sum);
            if sum != [be(&entry[16..]), be(&entry[20..])] {
                return Err(invalid("invalid committed WAL checksum"));
            }
            if frame + 1 == self.frames && be(&entry[4..]) != self.pages {
                return Err(invalid("WAL index does not end at its commit record"));
            }
            // A transaction may shrink the file; pages above the final boundary do not
            // belong to its snapshot even if earlier transactions wrote them.
            if be(&entry) <= self.pages {
                pages.insert(be(&entry) - 1, offset + 24);
            }
        }
        if sum != self.checksum {
            return Err(invalid(
                "committed WAL boundary checksum differs from its index",
            ));
        }
        Ok(Changed {
            pages,
            read_bytes: work,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[tokio::test]
    async fn sqlite_generated_frames_match_the_index_and_resume_after_the_old_commit() {
        super::super::isolate_thread();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let name = path.to_str().unwrap();
        super::super::init_db(name).await.unwrap();
        let (_db, conn) = super::super::connect(name).await.unwrap();
        let mut rows = conn.query("PRAGMA wal_autocheckpoint=0", ()).await.unwrap();
        while rows.next().await.unwrap().is_some() {}
        drop(rows);
        conn.execute("CREATE TABLE payload(bytes BLOB)", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO payload VALUES (zeroblob(1048576))", ())
            .await
            .unwrap();
        let base = Position::read(&path).unwrap().unwrap();
        let wal = dir.path().join("db-wal");
        let all = base.changed(&wal, None).unwrap();
        assert!(!all.pages.is_empty());
        conn.execute("INSERT INTO payload VALUES ('next')", ())
            .await
            .unwrap();
        let current = Position::read(&path).unwrap().unwrap();
        let changed = current.changed(&wal, Some(&base)).unwrap();
        assert!(!changed.pages.is_empty());
        assert!(changed.read_bytes < all.read_bytes / 10);
        let mut file = std::fs::OpenOptions::new().append(true).open(&wal).unwrap();
        // Data past mxFrame is not part of the transaction, even if it looks like a frame.
        file.write_all(&[42; 8192]).unwrap();
        assert_eq!(
            current.changed(&wal, Some(&base)).unwrap().pages,
            changed.pages
        );
    }

    #[tokio::test]
    async fn reset_truncated_and_corrupt_committed_frames_are_refused() {
        super::super::isolate_thread();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let name = path.to_str().unwrap();
        super::super::init_db(name).await.unwrap();
        let (_db, conn) = super::super::connect(name).await.unwrap();
        conn.execute("CREATE TABLE payload(bytes)", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO payload VALUES (1)", ())
            .await
            .unwrap();
        let position = Position::read(&path).unwrap().unwrap();
        let wal = dir.path().join("db-wal");
        let copied = dir.path().join("copied-wal");
        let mut bytes = std::fs::read(&wal).unwrap();
        bytes[60] ^= 1;
        std::fs::write(&copied, &bytes).unwrap();
        assert!(position.changed(&copied, None).is_err());
        bytes.truncate(33);
        std::fs::write(&copied, &bytes).unwrap();
        assert!(position.changed(&copied, None).is_err());
        let mut reset = position.clone();
        reset.salt[0] ^= 1;
        assert!(position.changed(&wal, Some(&reset)).is_err());
    }
}
