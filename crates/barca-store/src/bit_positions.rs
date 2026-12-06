//! Monotonic key-position sets in one anonymous sparse file per arena.
//!
//! An arena caches at most eight 1 KiB pages across all sets. A set reserves only a file
//! range and constant-size metadata; completed sets can be shared immutably behind Arc.
//! Empty sets open no file. The backing file closes with the last arena or set owner.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex};

const PAGE_WORDS: usize = 128;
const CACHE_PAGES: usize = 8;
type Buffer = [[u8; 8]; PAGE_WORDS];

struct Page {
    start: usize,
    bytes: Box<Buffer>,
    dirty: bool,
}

#[derive(Default)]
struct Pages {
    file: Option<File>,
    extent: u64,
    next_word: usize,
    cache: VecDeque<Page>,
}

fn poisoned() -> io::Error {
    io::Error::other("bit-position scratch lock poisoned")
}

impl Pages {
    fn flush(file: &mut Option<File>, page: &mut Page) -> io::Result<()> {
        if !page.dirty {
            return Ok(());
        }
        let file = file
            .as_mut()
            .ok_or_else(|| io::Error::other("bit-position scratch file absent"))?;
        file.seek(SeekFrom::Start(page.start as u64 * 8))?;
        file.write_all(page.bytes.as_ref().as_flattened())?;
        page.dirty = false;
        Ok(())
    }

    fn select(&mut self, word: usize, extend: bool) -> io::Result<usize> {
        let start = word / PAGE_WORDS * PAGE_WORDS;
        if let Some(at) = self.cache.iter().position(|page| page.start == start) {
            return Ok(at);
        }
        if self.cache.len() == CACHE_PAGES {
            Self::flush(
                &mut self.file,
                self.cache.front_mut().expect("cache is full"),
            )?;
            self.cache.pop_front();
        }
        let end = u64::try_from(start + PAGE_WORDS)
            .ok()
            .and_then(|words| words.checked_mul(8))
            .ok_or_else(|| io::Error::other("bit-position scratch range overflow"))?;
        if extend {
            if self.file.is_none() {
                self.file = Some(tempfile::tempfile()?);
            }
            if end > self.extent {
                self.file.as_mut().expect("opened above").set_len(end)?;
                self.extent = end;
            }
        }
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("bit-position scratch file absent"))?;
        let mut bytes = Box::new([[0; 8]; PAGE_WORDS]);
        file.seek(SeekFrom::Start(start as u64 * 8))?;
        file.read_exact(bytes.as_mut().as_flattened_mut())?;
        self.cache.push_back(Page {
            start,
            bytes,
            dirty: false,
        });
        Ok(self.cache.len() - 1)
    }

    fn word(&mut self, at: usize) -> io::Result<u64> {
        let page = self.select(at, false)?;
        Ok(u64::from_le_bytes(self.cache[page].bytes[at % PAGE_WORDS]))
    }
}

#[derive(Clone, Default)]
pub struct PositionArena(Arc<Mutex<Pages>>);

impl PositionArena {
    /// Reserve a disjoint bitmap range without opening or extending a file yet.
    pub fn allocate(&self, capacity: usize) -> io::Result<BitPositions> {
        let words = capacity
            .div_ceil(64)
            .div_ceil(PAGE_WORDS)
            .checked_mul(PAGE_WORDS)
            .ok_or_else(|| io::Error::other("bit-position scratch range overflow"))?;
        let mut pages = self.0.lock().map_err(|_| poisoned())?;
        let start = pages.next_word;
        let end = start
            .checked_add(words)
            .filter(|end| (*end as u128) * 8 <= u64::MAX as u128)
            .ok_or_else(|| io::Error::other("bit-position scratch range overflow"))?;
        pages.next_word = end;
        Ok(BitPositions {
            arena: self.clone(),
            start,
            capacity: Some(capacity),
            words: 0,
            count: 0,
        })
    }
}

#[derive(Default)]
pub struct BitPositions {
    arena: PositionArena,
    start: usize,
    capacity: Option<usize>,
    words: usize,
    count: usize,
}

impl BitPositions {
    /// Insert a position, returning whether it was new. Mutations require exclusive access.
    pub fn set(&mut self, at: usize) -> io::Result<bool> {
        if self.capacity.is_some_and(|capacity| at >= capacity) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "position outside reserved bitmap",
            ));
        }
        let word = at / 64;
        let bit = 1u64 << (at % 64);
        let mut pages = self.arena.0.lock().map_err(|_| poisoned())?;
        let index = pages.select(self.start + word, true)?;
        let page = &mut pages.cache[index];
        let bytes = &mut page.bytes[word % PAGE_WORDS];
        let previous = u64::from_le_bytes(*bytes);
        let new = previous & bit == 0;
        *bytes = (previous | bit).to_le_bytes();
        page.dirty |= new;
        self.words = self.words.max(word + 1);
        self.count += usize::from(new);
        Ok(new)
    }

    pub fn get(&self, at: usize) -> io::Result<bool> {
        let word = at / 64;
        if word >= self.words {
            return Ok(false);
        }
        let mut pages = self.arena.0.lock().map_err(|_| poisoned())?;
        Ok(pages.word(self.start + word)? & (1u64 << (at % 64)) != 0)
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Positions in ascending order. A read failure is yielded once, never treated as absence.
    pub fn iter(&self) -> Positions<'_> {
        Positions {
            set: self,
            next_word: 0,
            current: 0,
            base: 0,
            failed: false,
        }
    }
}

pub struct Positions<'a> {
    set: &'a BitPositions,
    next_word: usize,
    current: u64,
    base: usize,
    failed: bool,
}

impl Iterator for Positions<'_> {
    type Item = io::Result<usize>;
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.failed {
                return None;
            }
            if self.current != 0 {
                let bit = self.current.trailing_zeros() as usize;
                self.current &= self.current - 1;
                return Some(Ok(self.base + bit));
            }
            if self.next_word >= self.set.words {
                return None;
            }
            let value = self
                .set
                .arena
                .0
                .lock()
                .map_err(|_| poisoned())
                .and_then(|mut pages| pages.word(self.set.start + self.next_word));
            match value {
                Ok(value) => {
                    self.current = value;
                    self.base = self.next_word * 64;
                    self.next_word += 1;
                }
                Err(error) => {
                    self.failed = true;
                    return Some(Err(error));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn frozen_sets_share_storage_and_interleaved_cursors_keep_their_order() {
        let mut positions = BitPositions::default();
        let expected: Vec<_> = (0..20_000).filter(|i| i % 7 != 0).collect();
        for &at in &expected {
            assert!(positions.set(at).unwrap());
            assert!(!positions.set(at).unwrap());
        }
        let positions = Arc::new(positions);
        let shared = positions.clone();
        let mut first = positions.iter();
        let mut second = shared.iter();
        for &at in &expected {
            assert_eq!(first.next().unwrap().unwrap(), at);
            assert!(!shared.get(30_000).unwrap());
            assert!(shared.get(*expected.last().unwrap()).unwrap());
            assert_eq!(second.next().unwrap().unwrap(), at);
        }
        assert!(first.next().is_none() && second.next().is_none());
        assert_eq!(
            positions.iter().collect::<io::Result<Vec<_>>>().unwrap(),
            expected
        );
    }

    #[test]
    fn huge_sparse_positions_use_a_fixed_cache_and_empty_sets_open_nothing() {
        let mut positions = BitPositions::default();
        assert!(positions.is_empty());
        assert!(!positions.get(1_000_000_000).unwrap());
        assert!(positions.iter().next().is_none());
        assert!(positions.arena.0.lock().unwrap().file.is_none());
        assert!(positions.set(1_000_000_000).unwrap());
        assert!(positions.set(0).unwrap());
        assert!(positions.get(1_000_000_000).unwrap());
        assert!(!positions.get(999_999_999).unwrap());
        assert!(positions.get(0).unwrap());
        assert!(!positions.is_empty());
        assert!(positions.arena.0.lock().unwrap().cache.len() <= CACHE_PAGES);
    }

    #[test]
    fn many_sets_share_a_bounded_cache_without_aliasing_their_positions() {
        let arena = PositionArena::default();
        let mut sets = (0..1000)
            .map(|_| arena.allocate(20_000).unwrap())
            .collect::<Vec<_>>();
        for (i, set) in sets.iter_mut().enumerate() {
            set.set(i).unwrap();
        }
        assert!(arena.0.lock().unwrap().cache.len() <= CACHE_PAGES);
        for (i, set) in sets.iter().enumerate() {
            assert!(set.get(i).unwrap());
            assert!(!set.get(i + 1).unwrap());
            assert_eq!(set.iter().collect::<io::Result<Vec<_>>>().unwrap(), [i]);
        }
        assert!(sets[0].set(20_000).is_err());
        assert!(arena.0.lock().unwrap().cache.len() <= CACHE_PAGES);
        drop(arena);
        assert!(sets[999].get(999).unwrap(), "sets own the shared file");
    }

    #[test]
    fn read_failure_is_not_a_missing_member_or_a_successful_iteration() {
        let mut positions = BitPositions::default();
        positions.set(1).unwrap();
        {
            let mut pages = positions.arena.0.lock().unwrap();
            let Pages { file, cache, .. } = &mut *pages;
            for page in cache.iter_mut() {
                Pages::flush(file, page).unwrap();
            }
            file.as_mut().unwrap().set_len(0).unwrap();
            cache.clear();
        }
        assert_eq!(
            positions.get(1).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        let mut cursor = positions.iter();
        assert_eq!(
            cursor.next().unwrap().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert!(cursor.next().is_none());
    }
}
