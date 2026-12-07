//! Temporary fixed-width digests with one bounded read cache shared by all slices.
//!
//! Allocating slots extends an anonymous temporary file, not a vector of digests. The file
//! is opened lazily and is owned by the store and its slices; the last owner closes it.
//! Nothing is written to a project's state or artifact directories. Reads cache at most
//! 4,096 digests across the entire store, regardless of slice count or length.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex, MutexGuard};

const CACHE_SLOTS: usize = 4096;
const DIGEST_BYTES: usize = 32;

#[derive(Default)]
struct State {
    file: Option<File>,
    slots: usize,
    cache_start: usize,
    cache: Vec<[u8; DIGEST_BYTES]>,
}

/// One prediction's scratch storage. Empty stores open no file.
#[derive(Clone, Default)]
pub struct DigestSlots(Arc<Mutex<State>>);

/// A slice's positions cannot address another slice. Clones share ownership and one cache.
#[derive(Clone)]
pub struct DigestSlice {
    state: DigestSlots,
    start: usize,
    len: usize,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

impl DigestSlots {
    fn lock(&self) -> io::Result<MutexGuard<'_, State>> {
        self.0
            .lock()
            .map_err(|_| io::Error::other("digest scratch lock poisoned"))
    }

    /// Reserve zero-initialized slots without allocating a per-slot heap structure.
    pub fn allocate(&self, len: usize) -> io::Result<DigestSlice> {
        let mut state = self.lock()?;
        let start = state.slots;
        let end = start
            .checked_add(len)
            .ok_or_else(|| invalid("digest scratch range overflow"))?;
        let bytes = end
            .checked_mul(DIGEST_BYTES)
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| invalid("digest scratch size overflow"))?;
        if len > 0 {
            if state.file.is_none() {
                state.file = Some(tempfile::tempfile()?);
            }
            state.file.as_mut().expect("opened above").set_len(bytes)?;
        }
        state.slots = end;
        Ok(DigestSlice {
            state: self.clone(),
            start,
            len,
        })
    }
}

impl DigestSlice {
    /// Read one slot. Reads beyond the reserved slice are errors, never zero hashes.
    pub fn get(&self, index: usize) -> io::Result<[u8; DIGEST_BYTES]> {
        if index >= self.len {
            return Err(invalid("digest scratch index outside slice"));
        }
        let at = self.start + index;
        let mut state = self.state.lock()?;
        if at < state.cache_start || at - state.cache_start >= state.cache.len() {
            let block = at / CACHE_SLOTS * CACHE_SLOTS;
            let count = (state.slots - block).min(CACHE_SLOTS);
            let additional = count.saturating_sub(state.cache.len());
            state.cache.reserve_exact(additional);
            state.cache.resize(count, [0; DIGEST_BYTES]);
            let State { file, cache, .. } = &mut *state;
            let read = (|| {
                let file = file
                    .as_mut()
                    .ok_or_else(|| io::Error::other("digest scratch file absent"))?;
                file.seek(SeekFrom::Start((block * DIGEST_BYTES) as u64))?;
                file.read_exact(cache.as_flattened_mut())
            })();
            if let Err(error) = read {
                state.cache.clear();
                return Err(error);
            }
            state.cache_start = block;
        }
        Ok(state.cache[at - state.cache_start])
    }

    /// Replace a contiguous range. Input bytes are written directly without another copy.
    pub fn write(&self, offset: usize, values: &[[u8; DIGEST_BYTES]]) -> io::Result<()> {
        let end = offset
            .checked_add(values.len())
            .ok_or_else(|| invalid("digest scratch write overflow"))?;
        if end > self.len {
            return Err(invalid("digest scratch write outside slice"));
        }
        if values.is_empty() {
            return Ok(());
        }
        let mut state = self.state.lock()?;
        state.cache.clear();
        let file = state
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("digest scratch file absent"))?;
        file.seek(SeekFrom::Start(
            ((self.start + offset) * DIGEST_BYTES) as u64,
        ))?;
        file.write_all(values.as_flattened())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_slices_share_one_bounded_cache_and_preserve_overwrites() {
        let store = DigestSlots::default();
        let first = store.allocate(1_000_000).unwrap();
        let second = store.allocate(1_000_000).unwrap();
        first.write(0, &[[1; 32], [2; 32]]).unwrap();
        first.write(999_999, &[[3; 32]]).unwrap();
        second.write(0, &[[4; 32]]).unwrap();
        for _ in 0..3 {
            assert_eq!(first.get(0).unwrap(), [1; 32]);
            assert_eq!(first.get(1).unwrap(), [2; 32]);
            assert_eq!(first.get(500_000).unwrap(), [0; 32]);
            assert_eq!(first.get(999_999).unwrap(), [3; 32]);
            assert_eq!(second.get(0).unwrap(), [4; 32]);
            assert_eq!(second.get(999_999).unwrap(), [0; 32]);
            assert!(store.lock().unwrap().cache.capacity() <= CACHE_SLOTS);
        }
        assert_eq!(first.get(0).unwrap(), [1; 32]);
        first.write(0, &[[9; 32]]).unwrap();
        assert_eq!(first.get(0).unwrap(), [9; 32]);
        drop(store);
        assert_eq!(second.get(0).unwrap(), [4; 32], "slices own their storage");
    }

    #[test]
    fn extending_a_partly_cached_store_preserves_the_cache_budget() {
        let store = DigestSlots::default();
        let first = store.allocate(3000).unwrap();
        assert_eq!(first.get(0).unwrap(), [0; 32]);
        let second = store.allocate(3000).unwrap();
        assert_eq!(second.get(0).unwrap(), [0; 32]);
        assert!(store.lock().unwrap().cache.capacity() <= CACHE_SLOTS);
    }

    #[test]
    fn empty_and_invalid_ranges_do_not_open_or_extend_storage() {
        let store = DigestSlots::default();
        let empty = store.allocate(0).unwrap();
        empty.write(0, &[]).unwrap();
        assert!(empty.get(0).is_err());
        assert!(empty.write(0, &[[1; 32]]).is_err());
        assert!(store.lock().unwrap().file.is_none());
        assert!(store.allocate(usize::MAX).is_err());
        assert_eq!(store.lock().unwrap().slots, 0);
        let slice = store.allocate(2).unwrap();
        assert!(slice.write(1, &[[1; 32], [2; 32]]).is_err());
        assert!(slice.write(usize::MAX, &[[1; 32]]).is_err());
        assert_eq!(slice.get(1).unwrap(), [0; 32]);
    }
}
