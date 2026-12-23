//! A prediction's source keys and value digests, indexed on disposable disk storage.
//!
//! Parsing writes one entry at a time. SQLite's page cache is 128 KiB, mapping is disabled,
//! and at most one window of 4,096 entries is retained for reads. The key uniqueness tree
//! is maintained during insertion, so repeated-key detection needs no domain-sized sort.
//! This database is local scratch state, never project metadata or a recoverable snapshot.

// Opaque keys/ids are BLOBs: local-driver TEXT reads stop at embedded NULs.
use barca_model::BarcaError;
use futures::executor::block_on;
use sha2::{Digest, Sha256};
use std::sync::Mutex;

const WINDOW: usize = 4096;

#[derive(Clone)]
pub struct Entry {
    pub key: String,
    pub digest: Option<[u8; 32]>,
}

struct State {
    connection: libsql::Connection,
    start: usize,
    entries: Vec<Entry>,
    lookup: bool,
}

pub struct SourceIndex {
    // Close the connection before deleting its directory.
    state: Mutex<State>,
    _directory: tempfile::TempDir,
    len: usize,
    keyed: bool,
    repeated: bool,
}

fn scratch(error: impl std::fmt::Display) -> BarcaError {
    BarcaError::Other(format!("prediction source scratch: {error}"))
}

fn decode(row: libsql::Row) -> Result<Entry, BarcaError> {
    let digest = match row.get_value(1).map_err(scratch)? {
        libsql::Value::Null => None,
        libsql::Value::Blob(bytes) => Some(
            bytes
                .try_into()
                .map_err(|_| scratch("invalid value digest"))?,
        ),
        _ => return Err(scratch("invalid value digest type")),
    };
    Ok(Entry {
        key: String::from_utf8(row.get::<Vec<u8>>(0).map_err(scratch)?).map_err(scratch)?,
        digest,
    })
}

impl SourceIndex {
    /// A source error is the inner result; scratch storage errors are infrastructure errors.
    /// All libSQL operations here use the local core backend. Its futures perform local
    /// SQLite calls, without Tokio I/O or runtime scheduling; they can be driven from a
    /// synchronous parser callback even when the caller is already inside a Tokio runtime.
    pub fn read(reader: impl std::io::Read) -> Result<Result<Self, String>, BarcaError> {
        Self::build(|append| barca_model::keyed::visit_source_entries(reader, append))
    }

    /// Match source projection's physical object-member order while retaining the last
    /// value digest for repeated keys. Unselected entries count toward the original domain.
    pub fn read_projected(
        reader: impl std::io::Read,
        selected: &std::collections::BTreeSet<String>,
    ) -> Result<Result<(usize, Self), String>, BarcaError> {
        let mut count = 0usize;
        let index = Self::build_with(
            |append| {
                barca_model::keyed::visit_source_entries(reader, |key, digest| {
                    count = count.saturating_add(1);
                    if selected.contains(key) {
                        append(key, digest)
                    } else {
                        Ok(())
                    }
                })
            },
            false,
        )?;
        Ok(index.map(|index| (count, index)))
    }

    /// Index a literal axis without serializing a second copy of its JSON text.
    pub fn from_keys(keys: impl IntoIterator<Item = String>) -> Result<Self, BarcaError> {
        Self::build(|append| {
            for key in keys {
                append(&key, None)?;
            }
            Ok(false)
        })?
        .map_err(scratch)
    }

    /// Command-local snapshot identity: ordered, length-framed normalized key strings.
    pub fn keys_digest(keys: impl IntoIterator<Item = String>) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"barca-literal-axis-v1\0");
        for key in keys {
            hash.update((key.len() as u64).to_le_bytes());
            hash.update(key.as_bytes());
        }
        hash.finalize().into()
    }

    fn build(
        load: impl FnOnce(
            &mut dyn FnMut(&str, Option<[u8; 32]>) -> Result<(), String>,
        ) -> Result<bool, String>,
    ) -> Result<Result<Self, String>, BarcaError> {
        Self::build_with(load, true)
    }

    fn build_with(
        load: impl FnOnce(
            &mut dyn FnMut(&str, Option<[u8; 32]>) -> Result<(), String>,
        ) -> Result<bool, String>,
        normalize_objects: bool,
    ) -> Result<Result<Self, String>, BarcaError> {
        let directory = tempfile::tempdir()?;
        let database =
            block_on(libsql::Builder::new_local(directory.path().join("keys.db")).build())
                .map_err(scratch)?;
        let connection = database.connect().map_err(scratch)?;
        block_on(connection.execute_batch(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-128; \
             PRAGMA mmap_size=0; PRAGMA temp_store=FILE; \
             CREATE TABLE entries (id INTEGER PRIMARY KEY, key BLOB NOT NULL, digest BLOB); \
             CREATE TABLE seen (key BLOB PRIMARY KEY, first_id INTEGER NOT NULL, last_id INTEGER NOT NULL) WITHOUT ROWID; BEGIN;",
        ))
        .map_err(scratch)?;
        let insert = block_on(connection.prepare("INSERT INTO entries VALUES (?1, ?2, ?3)"))
            .map_err(scratch)?;
        let seen = block_on(connection.prepare("INSERT OR IGNORE INTO seen VALUES (?1, ?2, ?2)"))
            .map_err(scratch)?;
        let replace = block_on(connection.prepare("UPDATE seen SET last_id = ?2 WHERE key = ?1"))
            .map_err(scratch)?;
        let mut len = 0usize;
        let mut repeated = false;
        let mut failed = None;
        let parsed = load(&mut |key, digest| {
            let result = (|| {
                let id = i64::try_from(len).map_err(scratch)?;
                seen.reset();
                let duplicate =
                    block_on(seen.execute(libsql::params![key.as_bytes().to_vec(), id]))
                        .map_err(scratch)?
                        == 0;
                repeated |= duplicate;
                if duplicate {
                    replace.reset();
                    block_on(replace.execute(libsql::params![key.as_bytes().to_vec(), id]))
                        .map_err(scratch)?;
                }
                insert.reset();
                block_on(insert.execute(libsql::params![
                    id,
                    key.as_bytes().to_vec(),
                    digest.map(|digest| digest.to_vec())
                ]))
                .map_err(scratch)?;
                len += 1;
                Ok::<_, BarcaError>(())
            })();
            if let Err(error) = result {
                failed = Some(error);
                return Err("scratch write failed".to_string());
            }
            Ok(())
        });
        drop(insert);
        drop(seen);
        drop(replace);
        if let Some(error) = failed {
            return Err(error);
        }
        let keyed = match parsed {
            Ok(keyed) => keyed,
            Err(error) => return Ok(Err(error)),
        };
        if keyed && repeated && !normalize_objects {
            block_on(connection.execute_batch("UPDATE entries SET digest = (SELECT last.digest FROM seen JOIN entries AS last ON last.id = seen.last_id WHERE seen.key = entries.key)")).map_err(scratch)?;
        }
        if repeated && (normalize_objects || !keyed) {
            // A repeated key is one key at its first position, with an object's last value,
            // as the ordinary source reader has it (a list has no values). Normalize on
            // disk after learning the root kind.
            block_on(connection.execute_batch(
                "CREATE TABLE normalized (id INTEGER PRIMARY KEY, key BLOB NOT NULL, digest BLOB); \
                 INSERT INTO normalized SELECT row_number() OVER (ORDER BY seen.first_id) - 1, \
                 seen.key, entries.digest FROM seen JOIN entries ON entries.id = seen.last_id; \
                 DROP TABLE entries; ALTER TABLE normalized RENAME TO entries;",
            ))
            .map_err(scratch)?;
            let mut rows =
                block_on(connection.query("SELECT count(*) FROM entries", ())).map_err(scratch)?;
            len = block_on(rows.next())
                .map_err(scratch)?
                .ok_or_else(|| scratch("missing normalized count"))?
                .get::<i64>(0)
                .map_err(scratch)? as usize;
        }
        block_on(connection.execute_batch("COMMIT; DROP TABLE seen;")).map_err(scratch)?;
        Ok(Ok(Self {
            state: Mutex::new(State {
                connection,
                start: 0,
                entries: Vec::new(),
                lookup: false,
            }),
            _directory: directory,
            len,
            keyed,
            repeated,
        }))
    }

    /// A selected axis in original source order. Projection preserves dictionary value
    /// digests, and retains only the source's read window.
    pub fn project_keys(
        &self,
        selected: &std::collections::BTreeSet<String>,
    ) -> Result<Self, BarcaError> {
        let mut read_error = None;
        let projected = Self::build(|append| {
            for at in 0..self.len() {
                let entry = self.entry(at).map_err(|error| {
                    read_error = Some(error);
                    "source scratch read failed".to_string()
                })?;
                if selected.contains(&entry.key) {
                    append(&entry.key, entry.digest)?;
                }
            }
            Ok(self.keyed)
        })?;
        if let Some(error) = read_error {
            return Err(error);
        }
        projected.map_err(scratch)
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn is_keyed(&self) -> bool {
        self.keyed
    }

    pub fn has_repeated_key(&self) -> bool {
        self.repeated
    }

    /// An explanation can read a parsed key outside the current window. Build the key
    /// lookup lazily on disk; this never replaces or expands the sequential read cache.
    pub fn digest_for(&self, key: &str) -> Result<Option<[u8; 32]>, BarcaError> {
        let mut state = self.state.lock().map_err(scratch)?;
        if !state.lookup {
            block_on(
                state
                    .connection
                    .execute_batch("CREATE INDEX key_lookup ON entries(key)"),
            )
            .map_err(scratch)?;
            state.lookup = true;
        }
        let mut rows = block_on(state.connection.query(
            "SELECT key, digest FROM entries WHERE key = ?1 ORDER BY id LIMIT 1",
            [key.as_bytes().to_vec()],
        ))
        .map_err(scratch)?;
        block_on(rows.next())
            .map_err(scratch)?
            .map(decode)
            .transpose()
            .map(|entry| entry.and_then(|entry| entry.digest))
    }

    /// Read one entry without replacing the sequential read window. A compound domain
    /// can address one snapshot along slow and fast axes without page-window thrashing.
    pub fn point_entry(&self, at: usize) -> Result<Entry, BarcaError> {
        if at >= self.len {
            return Err(scratch("entry outside source"));
        }
        let state = self.state.lock().map_err(scratch)?;
        if at >= state.start && at - state.start < state.entries.len() {
            return Ok(state.entries[at - state.start].clone());
        }
        block_on(async {
            let mut rows = state
                .connection
                .query("SELECT key, digest FROM entries WHERE id = ?1", [at as i64])
                .await
                .map_err(scratch)?;
            let row = rows
                .next()
                .await
                .map_err(scratch)?
                .ok_or_else(|| scratch("source index entry absent"))?;
            decode(row)
        })
    }

    /// One entry in artifact order. The cache is replaced, never accumulated by node/window.
    pub fn entry(&self, at: usize) -> Result<Entry, BarcaError> {
        if at >= self.len {
            return Err(scratch("entry outside source"));
        }
        let mut state = self.state.lock().map_err(scratch)?;
        if at < state.start || at - state.start >= state.entries.len() {
            let start = at / WINDOW * WINDOW;
            state.entries = Vec::new();
            let entries = block_on(async {
                let mut rows = state
                    .connection
                    .query(
                        "SELECT key, digest FROM entries WHERE id >= ?1 ORDER BY id LIMIT ?2",
                        libsql::params![start as i64, WINDOW as i64],
                    )
                    .await
                    .map_err(scratch)?;
                let mut entries = Vec::new();
                while let Some(row) = rows.next().await.map_err(scratch)? {
                    entries.push(decode(row)?);
                }
                Ok::<_, BarcaError>(entries)
            })?;
            state.entries = entries;
            state.start = start;
        }
        state
            .entries
            .get(at - state.start)
            .cloned()
            .ok_or_else(|| scratch("source index entry absent"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_shared_axes_do_not_replace_the_fast_axis_read_window() {
        let keys = (0..5000).map(|i| format!("key-{i}")).collect::<Vec<_>>();
        let index = std::sync::Arc::new(
            SourceIndex::read(serde_json::to_vec(&keys).unwrap().as_slice())
                .unwrap()
                .unwrap(),
        );
        let domain = crate::source_domain::SourceDomain::new(vec![
            ("a".into(), index.clone()),
            ("z".into(), index.clone()),
        ])
        .unwrap();
        index.entry(4321).unwrap();
        for row in 0..20 {
            assert_eq!(
                domain.entry(0, row * 5000 + 4321).unwrap().key,
                format!("key-{row}")
            );
            assert_eq!(index.state.lock().unwrap().start, 4096);
        }
        assert!(index.point_entry(index.len()).is_err());
    }

    #[tokio::test]
    async fn a_large_source_is_indexed_in_order_with_bounded_read_windows() {
        let text = format!(
            "{{{}}}",
            (0..20_000)
                .map(|i| format!(r#""k{i}\u0000tail":{i}"#))
                .collect::<Vec<_>>()
                .join(",")
        );
        let index = SourceIndex::read(text.as_bytes()).unwrap().unwrap();
        assert!(index.is_keyed());
        assert!(!index.has_repeated_key());
        assert_eq!(index.len(), 20_000);
        let expected = barca_model::keyed::read_source_digests(&text).unwrap();
        for at in [19_999, 0, 4095, 4096, 10_000, 1] {
            let entry = index.entry(at).unwrap();
            assert_eq!(entry.key, expected.key(at));
            assert_eq!(
                entry.digest.map(|d| barca_model::hash::hex(&d)),
                expected.value_hash(at)
            );
            assert!(index.state.lock().unwrap().entries.capacity() <= WINDOW);
        }
        assert!(index.entry(index.len()).is_err());
        let path = index._directory.path().to_owned();
        drop(index);
        assert!(!path.exists());
    }

    #[test]
    fn repeated_object_keys_keep_first_positions_and_last_value_digests() {
        let text = r#"{"z\u0000tail":1,"a":{"v":2},"z\u0000tail":[3],"b":4,"a":null}"#;
        let index = SourceIndex::read(text.as_bytes()).unwrap().unwrap();
        let barca_model::keyed::SourceKeys::Keyed(expected, hashes) =
            barca_model::keyed::read_source(text).unwrap()
        else {
            panic!("object source");
        };
        assert_eq!(index.len(), expected.len());
        for (at, key) in expected.iter().enumerate() {
            let entry = index.entry(at).unwrap();
            assert_eq!(&entry.key, key);
            assert_eq!(
                entry.digest.map(|d| barca_model::hash::hex(&d)),
                hashes.get(key).cloned()
            );
        }
    }

    #[test]
    fn parsed_key_lookups_are_byte_exact_and_do_not_replace_the_read_window() {
        let index = SourceIndex::read(br#"{"x":1,"x\u0000":2,"x]":3}"#.as_slice())
            .unwrap()
            .unwrap();
        index.entry(0).unwrap();
        for (at, key) in ["x", "x\0", "x]"].iter().enumerate() {
            assert_eq!(
                index.digest_for(key).unwrap(),
                index.entry(at).unwrap().digest
            );
        }
        assert!(index.digest_for("absent").unwrap().is_none());
        let state = index.state.lock().unwrap();
        assert_eq!(state.start, 0);
        assert_eq!(state.entries.len(), 3);
        assert!(state.lookup);
    }

    #[test]
    fn scratch_read_failure_is_an_error_instead_of_a_missing_entry() {
        let index = SourceIndex::read(b"[1]".as_slice()).unwrap().unwrap();
        block_on(
            index
                .state
                .lock()
                .unwrap()
                .connection
                .execute_batch("DROP TABLE entries"),
        )
        .unwrap();
        let error = match index.entry(0) {
            Ok(_) => panic!("a lost scratch table must not produce a key"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("prediction source scratch"));
    }

    #[test]
    fn direct_source_projection_counts_repeated_object_members_and_uses_last_values() {
        let text = br#"{"z":0,"a\u0000":1,"a\u0000":3}"#;
        let (count, projected) =
            SourceIndex::read_projected(text.as_slice(), &["a\0".into()].into())
                .unwrap()
                .unwrap();
        assert_eq!(count, 3);
        assert_eq!(projected.len(), 2);
        assert!(projected.is_keyed());
        assert_eq!(projected.entry(0).unwrap().key, "a\0");
        assert_eq!(projected.entry(1).unwrap().key, "a\0");
        let expected = SourceIndex::read(text.as_slice())
            .unwrap()
            .unwrap()
            .entry(1)
            .unwrap()
            .digest;
        assert_eq!(projected.entry(0).unwrap().digest, expected);
        assert_eq!(projected.entry(1).unwrap().digest, expected);
    }

    #[test]
    fn projected_axes_keep_source_order_duplicate_positions_and_value_digests() {
        let source = SourceIndex::read(br#"["z", "a", 1, "a", "b"]"#.as_slice())
            .unwrap()
            .unwrap();
        let projected = source
            .project_keys(&["a".into(), "1".into()].into())
            .unwrap();
        assert!(!projected.is_keyed());
        // A list's repeated key is one key at its first position (#1342).
        assert_eq!(source.len(), 4);
        assert_eq!(projected.len(), 2);
        assert!(!projected.has_repeated_key());
        assert_eq!(
            (0..projected.len())
                .map(|at| projected.entry(at).unwrap().key)
                .collect::<Vec<_>>(),
            ["a", "1"]
        );
        let keyed = SourceIndex::read(br#"{"z":1,"a":2,"z":3}"#.as_slice())
            .unwrap()
            .unwrap();
        let projected = keyed.project_keys(&["z".into()].into()).unwrap();
        assert!(projected.is_keyed());
        assert_eq!(projected.len(), 1);
        assert_eq!(projected.entry(0).unwrap().key, "z");
        assert_eq!(
            projected.entry(0).unwrap().digest,
            keyed.entry(0).unwrap().digest
        );
        let empty = keyed.project_keys(&["absent".into()].into()).unwrap();
        assert!(empty.is_keyed());
        assert!(empty.is_empty());
    }

    #[test]
    fn projection_crosses_read_windows_and_propagates_scratch_failures() {
        let source = SourceIndex::from_keys((0..10_000).map(|at| format!("k{at}"))).unwrap();
        let projected = source
            .project_keys(&["k0".into(), "k9999".into()].into())
            .unwrap();
        assert_eq!(projected.len(), 2);
        assert_eq!(projected.entry(0).unwrap().key, "k0");
        assert_eq!(projected.entry(1).unwrap().key, "k9999");
        assert!(source.state.lock().unwrap().entries.len() <= WINDOW);
        block_on(
            source
                .state
                .lock()
                .unwrap()
                .connection
                .execute_batch("DROP TABLE entries"),
        )
        .unwrap();
        assert!(source.project_keys(&["k0".into()].into()).is_err());
    }

    #[test]
    fn empty_sources_duplicates_and_invalid_json_keep_their_meaning() {
        for (text, keyed, repeated, count) in [
            ("{}", true, false, 0),
            ("[]", false, false, 0),
            (r#"["a", 2, null, "a"]"#, false, true, 2),
            (r#"{"a":1,"b":2,"a":3}"#, true, true, 2),
        ] {
            let index = SourceIndex::read(text.as_bytes()).unwrap().unwrap();
            assert_eq!(index.is_keyed(), keyed);
            assert_eq!(index.has_repeated_key(), repeated);
            assert_eq!(index.len(), count);
            assert_eq!(index.is_empty(), count == 0);
        }
        for text in ["null", "{\"a\":", "[1,", "[1] trailing"] {
            assert!(SourceIndex::read(text.as_bytes()).unwrap().is_err());
        }
    }
}

#[cfg(test)]
mod literal_tests {
    use super::*;

    #[test]
    fn literal_snapshots_are_ordered_byte_exact_and_detect_duplicate_identities() {
        let keys = vec!["z\0tail".to_string(), "a".into(), "z\0tail".into()];
        let index = SourceIndex::from_keys(keys.clone()).unwrap();
        assert!(!index.is_keyed());
        assert!(index.has_repeated_key());
        // The repeated identity is one key at its first position (#1342).
        for (i, key) in keys.iter().take(2).enumerate() {
            assert_eq!(index.entry(i).unwrap().key, *key);
        }
        assert_ne!(
            SourceIndex::keys_digest(["a".into(), "bc".into()]),
            SourceIndex::keys_digest(["ab".into(), "c".into()])
        );
        assert_ne!(
            SourceIndex::keys_digest(["a".into(), "b".into()]),
            SourceIndex::keys_digest(["b".into(), "a".into()])
        );
        assert_ne!(
            SourceIndex::keys_digest(["".into()]),
            SourceIndex::keys_digest([])
        );
        assert_eq!(index.len(), 2);
    }
}
