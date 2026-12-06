//! Independent streaming verification of versioned metadata backup digests.
//!
//! This reads the restored bytes rather than trusting the mutable local checksum index.
//! Legacy sidecars retain their whole-file SHA-256; new page roots name their algorithm.
use barca_model::process::Until;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

pub(super) const PREFIX: &str = "sha256-pages-v1:";
const FANOUT: u64 = 128;

fn hash(domain: &[u8], number: u64, bytes: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update(number.to_le_bytes());
    hash.update(bytes);
    hash.finalize().into()
}

fn check(until: Until<'_>) -> io::Result<()> {
    until
        .check()
        .map_err(|_| io::Error::new(io::ErrorKind::Interrupted, "backup verification cancelled"))
}

fn node(
    source: &mut File,
    pages: u64,
    page: &mut [u8],
    level: u32,
    block: u64,
    until: Until<'_>,
) -> io::Result<[u8; 32]> {
    let mut bytes = [0; 4096];
    for child in 0..FANOUT {
        check(until)?;
        let index = block * FANOUT + child;
        if index * FANOUT.pow(level) >= pages {
            break;
        }
        let value = if level == 0 {
            source.read_exact(page)?;
            hash(b"barca backup checksum page v1\0", index, page)
        } else {
            node(source, pages, page, level - 1, index, until)?
        };
        bytes[child as usize * 32..(child as usize + 1) * 32].copy_from_slice(&value);
    }
    let mut domain = b"barca backup checksum node v1\0".to_vec();
    domain.extend_from_slice(&level.to_le_bytes());
    Ok(hash(&domain, block, &bytes))
}

/// Compute a page root in one sequential pass and O(log(page count)) memory.
pub(super) fn pages(path: &Path, until: Until<'_>) -> io::Result<String> {
    check(until)?;
    let size = super::delta::page_size(path)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid SQLite page size"))?;
    let mut source = File::open(path)?;
    let len = source.metadata()?.len();
    let pages = len / u64::from(size);
    if len == 0 || !len.is_multiple_of(u64::from(size)) || pages >= u64::from(u32::MAX) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid SQLite page count",
        ));
    }
    let mut count = pages;
    let mut level = 0;
    while count > FANOUT {
        count = count.div_ceil(FANOUT);
        level += 1;
    }
    let root = node(
        &mut source,
        pages,
        &mut vec![0; size as usize],
        level,
        0,
        until,
    )?;
    let mut definition = Vec::from(size.to_le_bytes());
    definition.extend_from_slice(&root);
    let root = hash(b"barca backup checksum root v1\0", pages, &definition);
    check(until)?;
    Ok(format!("{PREFIX}{}", barca_model::hash::hex(&root)))
}

pub(super) fn matches(path: &Path, want: &str) -> Result<(), String> {
    matches_until(path, want, Until::done())
}

pub(super) fn matches_until(path: &Path, want: &str, until: Until<'_>) -> Result<(), String> {
    check(until).map_err(|e| e.to_string())?;
    let got = if want.starts_with(PREFIX) {
        pages(path, until)
    } else if want.len() == 64 && want.bytes().all(|b| b.is_ascii_hexdigit()) {
        barca_model::hash::file_sha256(path)
    } else {
        return Err("unsupported metadata backup digest".into());
    }
    .map_err(|e| format!("could not read {}: {e}", path.display()))?;
    if got != want {
        return Err(format!("backup digest {got} differs from recorded {want}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Seek, SeekFrom, Write};

    #[test]
    fn streaming_roots_match_the_index_at_every_tree_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        for count in [1, 127, 128, 129, 16384, 16385] {
            let mut file = File::create(&path).unwrap();
            for n in 0..count {
                let mut bytes = [n as u8; 512];
                if n == 0 {
                    bytes[..16].copy_from_slice(b"SQLite format 3\0");
                    bytes[16..18].copy_from_slice(&512u16.to_be_bytes());
                }
                file.write_all(&bytes).unwrap();
            }
            drop(file);
            let index_dir = tempfile::tempdir().unwrap();
            let (index, _) =
                super::super::integrity::Index::build(&path, index_dir.path(), 512).unwrap();
            let root = pages(&path, Until::done()).unwrap();
            assert_eq!(root, index.digest(), "{count} pages");
            matches(&path, &root).unwrap();
            let sha = barca_model::hash::file_sha256(&path).unwrap();
            matches(&path, &sha).unwrap();
            let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(100)).unwrap();
            file.write_all(b"changed").unwrap();
            assert!(matches(&path, &root).is_err());
            assert!(matches(&path, &sha).is_err());
        }
    }
}
