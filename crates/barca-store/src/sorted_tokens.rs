//! Whole-input prediction tokens, indexed by token and display id on disposable disk.
//!
//! A fan-in's cache hash sorts tokens; its explanation hashes them in display-id order.
//! Both walks use the same entries, without retaining the whole input in either order.

// Opaque keys/ids are BLOBs: local-driver TEXT reads stop at embedded NULs.
use barca_model::BarcaError;
use futures::executor::block_on;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::sync::{Arc, Mutex};

const WINDOW: usize = 4096;

#[derive(Clone, Copy)]
enum Encoding {
    Digest,
    Text,
}

impl Encoding {
    fn text<'a>(self, bytes: &'a [u8]) -> Result<Cow<'a, str>, BarcaError> {
        match self {
            Self::Digest if bytes.len() == 32 => Ok(Cow::Owned(barca_model::hash::hex(bytes))),
            Self::Digest => Err(scratch("invalid token width")),
            Self::Text => std::str::from_utf8(bytes)
                .map(Cow::Borrowed)
                .map_err(scratch),
        }
    }
}

pub struct SortedTokens {
    connection: Mutex<libsql::Connection>,
    _directory: tempfile::TempDir,
    component: Option<String>,
    encoding: Encoding,
}

fn scratch(error: impl std::fmt::Display) -> BarcaError {
    BarcaError::Other(format!("prediction fan-in scratch: {error}"))
}

impl SortedTokens {
    /// Repeated display ids replace their earlier token, as the held run-hash map does.
    /// Equal tokens for distinct ids remain distinct contributions.
    /// Only the local libSQL core backend is used; its futures perform synchronous SQLite
    /// calls and need no Tokio runtime scheduling.
    pub fn build(
        entries: impl IntoIterator<Item = Result<(String, [u8; 32]), BarcaError>>,
    ) -> Result<Arc<Self>, BarcaError> {
        Self::build_encoded(
            entries
                .into_iter()
                .map(|entry| entry.map(|(id, token)| (id, token.to_vec()))),
            Encoding::Digest,
        )
    }

    /// Exact variable-width tokens, such as a run hash plus an output revision or a cutoff
    /// token. Their bytes and both ordering rules match the ordinary in-memory protocol.
    pub fn build_tokens(
        entries: impl IntoIterator<Item = Result<(String, String), BarcaError>>,
    ) -> Result<Arc<Self>, BarcaError> {
        Self::build_encoded(
            entries
                .into_iter()
                .map(|entry| entry.map(|(id, token)| (id, token.into_bytes()))),
            Encoding::Text,
        )
    }

    fn build_encoded(
        entries: impl IntoIterator<Item = Result<(String, Vec<u8>), BarcaError>>,
        encoding: Encoding,
    ) -> Result<Arc<Self>, BarcaError> {
        let directory = tempfile::tempdir()?;
        let database =
            block_on(libsql::Builder::new_local(directory.path().join("tokens.db")).build())
                .map_err(scratch)?;
        let connection = database.connect().map_err(scratch)?;
        block_on(connection.execute_batch(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-128; \
             PRAGMA mmap_size=0; PRAGMA temp_store=FILE; \
             CREATE TABLE tokens (id BLOB PRIMARY KEY, token BLOB NOT NULL, ordinal INTEGER NOT NULL) WITHOUT ROWID; \
             CREATE INDEX token_order ON tokens(token, id); BEGIN;",
        ))
        .map_err(scratch)?;
        let insert =
            block_on(connection.prepare("INSERT OR REPLACE INTO tokens VALUES (?1, ?2, ?3)"))
                .map_err(scratch)?;
        for (ordinal, entry) in entries.into_iter().enumerate() {
            let (id, token) = entry?;
            insert.reset();
            block_on(insert.execute(libsql::params![id.into_bytes(), token, ordinal as i64]))
                .map_err(scratch)?;
        }
        drop(insert);
        block_on(connection.execute_batch("COMMIT")).map_err(scratch)?;
        let component = block_on(async {
            let mut rows = connection
                .query("SELECT token FROM tokens ORDER BY id", ())
                .await
                .map_err(scratch)?;
            let mut hash = Sha256::new();
            let mut any = false;
            while let Some(row) = rows.next().await.map_err(scratch)? {
                if any {
                    hash.update(b"\n");
                }
                any = true;
                let bytes: Vec<u8> = row.get(0).map_err(scratch)?;
                hash.update(encoding.text(&bytes)?.as_bytes());
            }
            Ok::<_, BarcaError>(
                any.then(|| barca_model::hash::hex(&hash.finalize())[..16].to_string()),
            )
        })?;
        Ok(Arc::new(Self {
            connection: Mutex::new(connection),
            _directory: directory,
            component,
            encoding,
        }))
    }

    /// The short digest of tokens joined by newlines in display-id order, absent when empty.
    pub fn component(&self) -> Option<&str> {
        self.component.as_deref()
    }

    /// The last position for an exact display id, matching map replacement semantics.
    pub fn position(&self, id: &str) -> Result<Option<usize>, BarcaError> {
        let connection = self.connection.lock().map_err(scratch)?;
        let mut rows = block_on(connection.query(
            "SELECT ordinal FROM tokens WHERE id = ?1",
            [id.as_bytes().to_vec()],
        ))
        .map_err(scratch)?;
        block_on(rows.next())
            .map_err(scratch)?
            .map(|row| row.get::<i64>(0).map(|at| at as usize).map_err(scratch))
            .transpose()
    }

    /// Explanation precedence matches the held map: an exact aligned id when present,
    /// otherwise the complete input in display-id order.
    pub fn component_for(&self, aligned: Option<&str>) -> Result<Option<String>, BarcaError> {
        if let Some(id) = aligned {
            let connection = self.connection.lock().map_err(scratch)?;
            let mut rows = block_on(connection.query(
                "SELECT token FROM tokens WHERE id = ?1",
                [id.as_bytes().to_vec()],
            ))
            .map_err(scratch)?;
            if let Some(row) = block_on(rows.next()).map_err(scratch)? {
                let token: Vec<u8> = row.get(0).map_err(scratch)?;
                return Ok(Some(barca_model::hash::short_digest(
                    self.encoding.text(&token)?.as_bytes(),
                )));
            }
        }
        Ok(self.component.clone())
    }

    /// A separate bounded cursor per reader. Equal tokens are not deduplicated.
    pub fn iter(self: &Arc<Self>) -> Tokens {
        Tokens {
            index: self.clone(),
            page: Vec::new().into_iter(),
            after: None,
            done: false,
        }
    }
}

pub struct Tokens {
    index: Arc<SortedTokens>,
    page: std::vec::IntoIter<String>,
    after: Option<(Vec<u8>, Vec<u8>)>,
    done: bool,
}

impl Tokens {
    fn refill(&mut self) -> Result<(), BarcaError> {
        let connection = self.index.connection.lock().map_err(scratch)?;
        let (page, after) = block_on(async {
            let mut rows = match &self.after {
                None => connection.query("SELECT token, id FROM tokens ORDER BY token, id LIMIT ?1", [WINDOW as i64]).await,
                Some((token, id)) => connection.query(
                    "SELECT token, id FROM tokens WHERE (token, id) > (?1, ?2) ORDER BY token, id LIMIT ?3",
                    libsql::params![token.clone(), id.clone(), WINDOW as i64],
                ).await,
            }.map_err(scratch)?;
            let mut page = Vec::new();
            let mut after = None;
            while let Some(row) = rows.next().await.map_err(scratch)? {
                let token: Vec<u8> = row.get(0).map_err(scratch)?;
                page.push(self.index.encoding.text(&token)?.into_owned());
                after = Some((token, row.get::<Vec<u8>>(1).map_err(scratch)?));
            }
            Ok::<_, BarcaError>((page, after))
        })?;
        self.done = page.len() < WINDOW;
        if after.is_some() {
            self.after = after;
        }
        self.page = page.into_iter();
        Ok(())
    }
}

impl Iterator for Tokens {
    type Item = Result<String, BarcaError>;
    fn next(&mut self) -> Option<Self::Item> {
        if let Some(token) = self.page.next() {
            return Some(Ok(token));
        }
        if self.done {
            return None;
        }
        if let Err(error) = self.refill() {
            self.done = true;
            return Some(Err(error));
        }
        self.page.next().map(Ok)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn indexed_components_choose_the_exact_id_before_the_whole_input() {
        let index = SortedTokens::build([
            Ok(("f:a[k=x]".into(), [1; 32])),
            Ok(("f:a[k=x\0]".into(), [2; 32])),
        ])
        .unwrap();
        for (id, byte) in [("f:a[k=x]", 1), ("f:a[k=x\0]", 2)] {
            let expected =
                barca_model::hash::short_digest(barca_model::hash::hex(&[byte; 32]).as_bytes());
            assert_eq!(index.component_for(Some(id)).unwrap(), Some(expected));
        }
        for id in [None, Some("absent")] {
            assert_eq!(
                index.component_for(id).unwrap().as_deref(),
                index.component()
            );
        }
        let empty = SortedTokens::build([]).unwrap();
        assert!(empty.component_for(Some("absent")).unwrap().is_none());
    }

    #[test]
    fn repeated_ids_replace_tokens_while_distinct_ids_keep_equal_tokens() {
        let index = SortedTokens::build([
            Ok(("a".into(), [1; 32])),
            Ok(("b".into(), [2; 32])),
            Ok(("a".into(), [2; 32])),
        ])
        .unwrap();
        assert_eq!(index.position("a").unwrap(), Some(2));
        assert_eq!(index.position("b").unwrap(), Some(1));
        assert_eq!(index.position("absent").unwrap(), None);
        assert_eq!(
            index.iter().collect::<Result<Vec<_>, _>>().unwrap(),
            vec![barca_model::hash::hex(&[2; 32]); 2]
        );
        assert_eq!(
            index.component(),
            Some(
                barca_model::hash::short_digest(
                    format!(
                        "{}\n{}",
                        barca_model::hash::hex(&[2; 32]),
                        barca_model::hash::hex(&[2; 32])
                    )
                    .as_bytes()
                )
                .as_str()
            )
        );
    }

    #[test]
    fn folded_and_cutoff_tokens_preserve_exact_bytes_and_both_orders() {
        let entries = [
            ("z", "hash+output:revision\0雪"),
            ("a", "cutoff[k=a]:old"),
            ("b\0", ""),
            ("a", "cutoff[k=a]:new"),
            ("same", "hash+output:revision\0雪"),
        ];
        let index = SortedTokens::build_tokens(
            entries
                .iter()
                .map(|(id, token)| Ok((id.to_string(), token.to_string()))),
        )
        .unwrap();
        let held: std::collections::BTreeMap<_, _> = entries.into_iter().collect();
        let mut tokens = held
            .values()
            .map(|value| value.to_string())
            .collect::<Vec<_>>();
        tokens.sort();
        assert_eq!(index.iter().collect::<Result<Vec<_>, _>>().unwrap(), tokens);
        let component = barca_model::hash::short_digest(
            held.values()
                .copied()
                .collect::<Vec<_>>()
                .join("\n")
                .as_bytes(),
        );
        assert_eq!(index.component(), Some(component.as_str()));
        assert_eq!(
            index.component_for(Some("a")).unwrap(),
            Some(barca_model::hash::short_digest(b"cutoff[k=a]:new"))
        );
        assert_eq!(
            index.component_for(Some("b\0")).unwrap(),
            Some(barca_model::hash::short_digest(b""))
        );
        assert_eq!(index.position("a").unwrap(), Some(3));
    }

    #[test]
    fn folded_token_cursors_cross_pages_and_fail_on_corrupt_text() {
        let index = SortedTokens::build_tokens((0..10_000).map(|at| {
            Ok((
                format!("id-{at:05}"),
                format!("hash-{at:05}+output:revision-{at}"),
            ))
        }))
        .unwrap();
        let mut first = index.iter();
        let mut second = index.iter();
        for at in 0..10_000 {
            let expected = format!("hash-{at:05}+output:revision-{at}");
            assert_eq!(first.next().unwrap().unwrap(), expected);
            if at % 2 == 0 {
                assert_eq!(
                    second.next().unwrap().unwrap(),
                    format!("hash-{:05}+output:revision-{}", at / 2, at / 2)
                );
            }
        }
        assert!(first.next().is_none());
        block_on(index.connection.lock().unwrap().execute(
            "UPDATE tokens SET token = ?1 WHERE id = ?2",
            libsql::params![vec![255u8], b"id-00000".to_vec()],
        ))
        .unwrap();
        assert!(index.component_for(Some("id-00000")).is_err());
    }

    #[tokio::test]
    async fn both_orders_and_repeated_tokens_match_the_in_memory_protocol() {
        let mut entries: Vec<_> = (0..10_000)
            .rev()
            .map(|i| (format!("p[k={i}\0tail]"), [(i % 19) as u8; 32]))
            .collect();
        entries.extend([
            ("p[k=é]".to_string(), [4; 32]),
            ("p[k=a]]".to_string(), [5; 32]),
            ("p[k=a[]]".to_string(), [6; 32]),
            ("p[k=a\0z]".to_string(), [7; 32]),
            ("p[k=a\0a]".to_string(), [8; 32]),
        ]);
        let index = SortedTokens::build(entries.iter().cloned().map(Ok)).unwrap();
        let mut by_id = entries.clone();
        by_id.sort_by(|a, b| a.0.cmp(&b.0));
        let component = barca_model::hash::short_digest(
            by_id
                .iter()
                .map(|(_, d)| barca_model::hash::hex(d))
                .collect::<Vec<_>>()
                .join("\n")
                .as_bytes(),
        );
        assert_eq!(index.component(), Some(component.as_str()));
        let mut expected: Vec<_> = entries
            .iter()
            .map(|(_, d)| barca_model::hash::hex(d))
            .collect();
        expected.sort();
        assert_eq!(
            index.iter().collect::<Result<Vec<_>, _>>().unwrap(),
            expected
        );
        let mut cursor = index.iter();
        assert!(cursor.next().unwrap().is_ok());
        assert!(cursor.page.len() < WINDOW);
        let directory = index._directory.path().to_owned();
        drop(index);
        assert!(directory.exists(), "a live cursor owns its database");
        drop(cursor);
        assert!(!directory.exists());
        let empty = SortedTokens::build(std::iter::empty()).unwrap();
        assert_eq!(empty.component(), None);
        assert!(empty.iter().next().is_none());
    }
}
