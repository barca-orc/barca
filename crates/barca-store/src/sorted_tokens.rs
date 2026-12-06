//! Whole-input prediction tokens, indexed by token and display id on disposable disk.
//!
//! A fan-in's cache hash sorts tokens; its explanation hashes them in display-id order.
//! Both walks use the same entries, without retaining the whole input in either order.

// Opaque keys/ids are BLOBs: local-driver TEXT reads stop at embedded NULs.
use barca_model::BarcaError;
use futures::executor::block_on;
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

const WINDOW: usize = 4096;

pub struct SortedTokens {
    connection: Mutex<libsql::Connection>,
    _directory: tempfile::TempDir,
    component: Option<String>,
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
        let directory = tempfile::tempdir()?;
        let database =
            block_on(libsql::Builder::new_local(directory.path().join("tokens.db")).build())
                .map_err(scratch)?;
        let connection = database.connect().map_err(scratch)?;
        block_on(connection.execute_batch(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-128; \
             PRAGMA mmap_size=0; PRAGMA temp_store=FILE; \
             CREATE TABLE tokens (id BLOB PRIMARY KEY, token BLOB NOT NULL) WITHOUT ROWID; \
             CREATE INDEX token_order ON tokens(token, id); BEGIN;",
        ))
        .map_err(scratch)?;
        let insert = block_on(connection.prepare("INSERT OR REPLACE INTO tokens VALUES (?1, ?2)"))
            .map_err(scratch)?;
        for entry in entries {
            let (id, token) = entry?;
            insert.reset();
            block_on(insert.execute(libsql::params![id.into_bytes(), token.to_vec()]))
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
                hash.update(barca_model::hash::hex(&bytes).as_bytes());
            }
            Ok::<_, BarcaError>(
                any.then(|| barca_model::hash::hex(&hash.finalize())[..16].to_string()),
            )
        })?;
        Ok(Arc::new(Self {
            connection: Mutex::new(connection),
            _directory: directory,
            component,
        }))
    }

    /// The short digest of tokens joined by newlines in display-id order, absent when empty.
    pub fn component(&self) -> Option<&str> {
        self.component.as_deref()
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
                if token.len() != 32 {
                    return Err(scratch("invalid token width"));
                }
                page.push(barca_model::hash::hex(&token));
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
    fn repeated_ids_replace_tokens_while_distinct_ids_keep_equal_tokens() {
        let index = SortedTokens::build([
            Ok(("a".into(), [1; 32])),
            Ok(("b".into(), [2; 32])),
            Ok(("a".into(), [2; 32])),
        ])
        .unwrap();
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
