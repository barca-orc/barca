//! Optional text evidence by ordinal, with no per-key heap index.
//!
//! Descriptors share the prediction's bounded digest cache. Values are appended to one
//! anonymous scratch file and read one at a time; missing and empty values stay distinct.
use crate::digest_slots::{DigestSlice, DigestSlots};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Body {
    file: Option<File>,
    end: u64,
}

#[derive(Clone, Default)]
pub struct TextSlots(Arc<Mutex<Body>>);

#[derive(Clone)]
pub struct TextSlice {
    body: TextSlots,
    index: DigestSlice,
    len: usize,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

impl TextSlots {
    /// Reserve descriptors in the caller's shared cache, without opening a value file.
    pub fn allocate(&self, index: &DigestSlots, len: usize) -> io::Result<TextSlice> {
        Ok(TextSlice {
            body: self.clone(),
            index: index.allocate(len)?,
            len,
        })
    }
}

impl TextSlice {
    /// A replacement appends a new value; old bytes are disposable with the scratch file.
    pub fn set(&self, at: usize, value: Option<&str>) -> io::Result<()> {
        if at >= self.len {
            return Err(invalid("text scratch position outside slice"));
        }
        let mut descriptor = [0; 32];
        if let Some(value) = value {
            let mut body = self
                .body
                .0
                .lock()
                .map_err(|_| io::Error::other("text scratch lock poisoned"))?;
            let offset = body.end;
            let len =
                u64::try_from(value.len()).map_err(|_| invalid("text scratch value too large"))?;
            let end = offset
                .checked_add(len)
                .ok_or_else(|| invalid("text scratch size overflow"))?;
            if body.file.is_none() {
                body.file = Some(tempfile::tempfile()?);
            }
            let file = body.file.as_mut().expect("opened above");
            file.seek(SeekFrom::Start(offset))?;
            file.write_all(value.as_bytes())?;
            body.end = end;
            descriptor[..8].copy_from_slice(&offset.to_le_bytes());
            descriptor[8..16].copy_from_slice(&len.to_le_bytes());
            descriptor[31] = 1;
        }
        self.index.write(at, &[descriptor])
    }

    pub fn get(&self, at: usize) -> io::Result<Option<String>> {
        let descriptor = self.index.get(at)?;
        if descriptor == [0; 32] {
            return Ok(None);
        }
        if descriptor[31] != 1 || descriptor[16..31].iter().any(|byte| *byte != 0) {
            return Err(invalid("invalid text scratch descriptor"));
        }
        let offset = u64::from_le_bytes(descriptor[..8].try_into().expect("fixed width"));
        let len = u64::from_le_bytes(descriptor[8..16].try_into().expect("fixed width"));
        let end = offset
            .checked_add(len)
            .ok_or_else(|| invalid("text scratch read overflow"))?;
        let mut body = self
            .body
            .0
            .lock()
            .map_err(|_| io::Error::other("text scratch lock poisoned"))?;
        if end > body.end {
            return Err(invalid("text scratch descriptor outside body"));
        }
        let len = usize::try_from(len).map_err(|_| invalid("text scratch value too large"))?;
        let file = body
            .file
            .as_mut()
            .ok_or_else(|| invalid("text scratch body absent"))?;
        let mut bytes = vec![0; len];
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut bytes)?;
        String::from_utf8(bytes)
            .map(Some)
            .map_err(|error| invalid(&error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_text_evidence_shares_storage_and_preserves_empty_and_opaque_values() {
        let index = DigestSlots::default();
        let store = TextSlots::default();
        let first = store.allocate(&index, 1_000_000).unwrap();
        let second = store.allocate(&index, 1_000_000).unwrap();
        assert!(store.0.lock().unwrap().file.is_none());
        first.set(0, Some("")).unwrap();
        first.set(4096, Some("revision:☃\0changed")).unwrap();
        second.set(999_999, Some("last")).unwrap();
        assert_eq!(first.get(0).unwrap().as_deref(), Some(""));
        assert_eq!(
            first.get(4096).unwrap().as_deref(),
            Some("revision:☃\0changed")
        );
        assert_eq!(first.get(999_999).unwrap(), None);
        assert_eq!(second.get(4096).unwrap(), None);
        first.set(4096, None).unwrap();
        assert_eq!(first.get(4096).unwrap(), None);
        first.set(0, Some("replacement")).unwrap();
        assert_eq!(first.get(0).unwrap().as_deref(), Some("replacement"));
        let lifetime = Arc::downgrade(&store.0);
        drop(store);
        drop(index);
        assert_eq!(second.get(999_999).unwrap().as_deref(), Some("last"));
        drop(first);
        drop(second);
        assert!(lifetime.upgrade().is_none());
    }

    #[test]
    fn invalid_and_truncated_text_evidence_are_errors_not_absence() {
        let index = DigestSlots::default();
        let store = TextSlots::default();
        let empty = store.allocate(&index, 0).unwrap();
        assert!(empty.set(0, Some("outside")).is_err());
        assert!(empty.get(0).is_err());
        assert!(store.0.lock().unwrap().file.is_none());
        let values = store.allocate(&index, 2).unwrap();
        values.set(1, Some("recorded")).unwrap();
        store
            .0
            .lock()
            .unwrap()
            .file
            .as_ref()
            .unwrap()
            .set_len(0)
            .unwrap();
        assert!(values.get(1).is_err());
        assert_eq!(values.get(0).unwrap(), None);
        let mut invalid = [0; 32];
        invalid[31] = 2;
        values.index.write(0, &[invalid]).unwrap();
        assert!(values.get(0).is_err());
    }
}
