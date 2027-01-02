//! First answers to prediction lookups, retained on disposable disk rather than in RAM.

use super::Answers;
use barca_model::BarcaError;
use barca_model::step_result::OutputRef;
use futures::executor::block_on;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Stored {
    output: Option<OutputRef>,
    // Public OutputRef JSON intentionally omits this field.
    digest: Option<String>,
}

struct Disk {
    connection: libsql::Connection,
    _directory: tempfile::TempDir,
}

#[derive(Default)]
pub(super) struct Replay {
    disk: Option<Disk>,
}

fn scratch(error: impl std::fmt::Display) -> BarcaError {
    BarcaError::Other(format!("prediction ledger scratch: {error}"))
}

impl Replay {
    pub(super) fn get(
        &self,
        id: &str,
        hash: &str,
    ) -> Result<Option<Option<OutputRef>>, BarcaError> {
        let Some(disk) = &self.disk else {
            return Ok(None);
        };
        let mut rows = block_on(disk.connection.query(
            "SELECT answer FROM answers WHERE id = ?1 AND hash = ?2",
            libsql::params![id.as_bytes().to_vec(), hash.as_bytes().to_vec()],
        ))
        .map_err(scratch)?;
        let Some(row) = block_on(rows.next()).map_err(scratch)? else {
            return Ok(None);
        };
        let bytes: Vec<u8> = row.get(0).map_err(scratch)?;
        let mut stored: Stored = serde_json::from_slice(&bytes).map_err(scratch)?;
        if let Some(output) = &mut stored.output {
            output.content_hash = stored.digest;
        }
        Ok(Some(stored.output))
    }

    pub(super) fn insert(&mut self, answers: &Answers) -> Result<(), BarcaError> {
        if answers.is_empty() {
            return Ok(());
        }
        if self.disk.is_none() {
            let directory = tempfile::tempdir()?;
            let database =
                block_on(libsql::Builder::new_local(directory.path().join("answers.db")).build())
                    .map_err(scratch)?;
            let connection = database.connect().map_err(scratch)?;
            block_on(connection.execute_batch(
                "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-128; \
                 PRAGMA mmap_size=0; PRAGMA temp_store=FILE; \
                 CREATE TABLE answers (id BLOB, hash BLOB, answer BLOB NOT NULL, PRIMARY KEY (id, hash)) WITHOUT ROWID;",
            )).map_err(scratch)?;
            self.disk = Some(Disk {
                connection,
                _directory: directory,
            });
        }
        let connection = &self.disk.as_ref().expect("opened above").connection;
        block_on(connection.execute_batch("BEGIN")).map_err(scratch)?;
        let insert =
            block_on(connection.prepare("INSERT OR IGNORE INTO answers VALUES (?1, ?2, ?3)"))
                .map_err(scratch)?;
        for ((id, hash), output) in answers {
            let stored = Stored {
                output: output.clone(),
                digest: output
                    .as_ref()
                    .and_then(|output| output.content_hash.clone()),
            };
            insert.reset();
            block_on(insert.execute(libsql::params![
                id.as_bytes().to_vec(),
                hash.as_bytes().to_vec(),
                serde_json::to_vec(&stored).map_err(scratch)?
            ]))
            .map_err(scratch)?;
        }
        drop(insert);
        block_on(connection.execute_batch("COMMIT")).map_err(scratch)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Authority(Arc<AtomicUsize>, usize);
    impl LedgerTransport for Authority {
        fn url(&self) -> &str {
            "http://authority"
        }
        fn health(&self) -> BoxFuture<'_, Result<ServerHealth, LedgerError>> {
            panic!("not used")
        }
        fn refresh<'a>(
            &'a self,
            _: &'a RefreshRequest,
        ) -> BoxFuture<'a, Result<RefreshAccepted, LedgerError>> {
            panic!("not used")
        }
        fn post_run<'a>(
            &'a self,
            _: &'a LedgerPost,
        ) -> BoxFuture<'a, Result<PostAccepted, LedgerError>> {
            panic!("not used")
        }
        fn lookup<'a>(
            &'a self,
            request: &'a LookupRequest,
        ) -> BoxFuture<'a, Result<LookupResponse, LedgerError>> {
            Box::pin(async move {
                let call = self.0.fetch_add(1, Ordering::SeqCst);
                if call == self.1 {
                    return Err(LedgerError::Unreachable("connection lost".into()));
                }
                Ok(LookupResponse {
                    graph_digest: None,
                    results: request
                        .hashes
                        .iter()
                        .map(|key| LookupEntry {
                            node_id: key.node_id.clone(),
                            run_hash: key.run_hash.clone(),
                            exists: !key.node_id.contains("miss"),
                            path: Some(format!("artifact-{call}")),
                            format: Some("json".into()),
                            size_bytes: Some(3),
                            digest: Some(format!("digest-{call}")),
                        })
                        .collect(),
                    identities: None,
                })
            })
        }
    }

    #[tokio::test]
    async fn windows_bound_active_answers_and_replay_first_hits_and_misses() {
        let calls = Arc::new(AtomicUsize::new(0));
        let ledger = Ledger::new(Authority(calls.clone(), usize::MAX)).for_prediction();
        for window in 0..100 {
            ledger
                .prefetch(vec![
                    (format!("node-{window}\0tail"), "hash\0x".into()),
                    (format!("miss-{window}"), "hash".into()),
                ])
                .await
                .unwrap();
            assert_eq!(ledger.inner.answers.lock().unwrap().len(), 2);
        }
        let before = calls.load(Ordering::SeqCst);
        ledger
            .prefetch(vec![
                ("node-0\0tail".into(), "hash\0x".into()),
                ("miss-0".into(), "hash".into()),
            ])
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), before);
        let answer = ledger.answer("node-0\0tail", "hash\0x").unwrap().unwrap();
        assert_eq!(answer.path, "artifact-0");
        assert_eq!(answer.content_hash.as_deref(), Some("digest-0"));
        assert!(matches!(ledger.answer("miss-0", "hash"), Some(None)));
        assert!(ledger.answer("node-1\0tail", "hash\0x").is_none());
        let path = ledger
            .inner
            .replay
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .disk
            .as_ref()
            .unwrap()
            ._directory
            .path()
            .to_owned();
        drop(ledger);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn a_later_unreachable_window_is_an_error_and_not_a_replayed_miss() {
        let calls = Arc::new(AtomicUsize::new(0));
        let ledger = Ledger::new(Authority(calls.clone(), 1)).for_prediction();
        ledger
            .prefetch(vec![("old".into(), "hash".into())])
            .await
            .unwrap();
        let error = ledger
            .prefetch(vec![("new".into(), "hash".into())])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("POST /ledger/lookup"));
        assert!(ledger.answer("new", "hash").is_none());
        ledger
            .prefetch(vec![("old".into(), "hash".into())])
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        ledger
            .prefetch(vec![("new".into(), "hash".into())])
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(ledger.answer("new", "hash").unwrap().is_some());
    }

    #[test]
    fn replay_storage_errors_are_not_cache_misses() {
        let mut replay = Replay::default();
        let mut answers = Answers::new();
        answers.insert(("node".into(), "hash".into()), None);
        replay.insert(&answers).unwrap();
        block_on(
            replay
                .disk
                .as_ref()
                .unwrap()
                .connection
                .execute_batch("DROP TABLE answers"),
        )
        .unwrap();
        assert!(replay.get("node", "hash").is_err());
    }
}
