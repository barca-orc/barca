//! Run-local scratch for completed artifact references. A materialization's public JSON
//! omits its content hash, so the private record stores the hash alongside that JSON.

use barca_model::{BarcaError, step_result::OutputRef};
use futures::executor::block_on;
use libsql::params;

pub struct RunOutputs {
    connection: libsql::Connection,
    _directory: tempfile::TempDir,
}

fn error(cause: impl std::fmt::Display) -> BarcaError {
    BarcaError::Other(format!("run output scratch: {cause}"))
}

fn decode(bytes: &[u8]) -> Result<OutputRef, BarcaError> {
    let (mut output, hash): (OutputRef, Option<String>) =
        serde_json::from_slice(bytes).map_err(error)?;
    output.content_hash = hash;
    Ok(output)
}

impl RunOutputs {
    pub fn new() -> Result<Self, BarcaError> {
        let directory = tempfile::tempdir()?;
        let database =
            block_on(libsql::Builder::new_local(directory.path().join("outputs.db")).build())
                .map_err(error)?;
        let connection = database.connect().map_err(error)?;
        block_on(connection.execute_batch(
            "PRAGMA journal_mode=DELETE; PRAGMA synchronous=OFF; PRAGMA cache_size=-128;
             PRAGMA mmap_size=0;
             CREATE TABLE outputs (id BLOB PRIMARY KEY, base BLOB NOT NULL, name BLOB NOT NULL, output BLOB NOT NULL) WITHOUT ROWID;
             CREATE INDEX outputs_by_base ON outputs(base,id);
             CREATE INDEX collect_order ON outputs(base,name,id);"
        )).map_err(error)?;
        Ok(Self {
            connection,
            _directory: directory,
        })
    }

    /// Commit one preparation window atomically. Recomputed display IDs replace older records.
    pub fn record<'a>(
        &mut self,
        entries: impl IntoIterator<Item = (&'a str, &'a str, &'a OutputRef)>,
    ) -> Result<(), BarcaError> {
        block_on(async {
            let tx = self.connection.transaction().await.map_err(error)?;
            let insert = tx
                .prepare("INSERT OR REPLACE INTO outputs VALUES (?1,?2,?3,?4)")
                .await
                .map_err(error)?;
            for (base, id, output) in entries {
                let bytes = serde_json::to_vec(&(output, &output.content_hash)).map_err(error)?;
                insert.reset();
                insert
                    .execute(params![
                        id.as_bytes(),
                        base.as_bytes(),
                        barca_model::safe_node_id(id).into_bytes(),
                        bytes
                    ])
                    .await
                    .map_err(error)?;
            }
            drop(insert);
            tx.commit().await.map_err(error)
        })
    }

    pub fn get(&self, id: &str) -> Result<Option<OutputRef>, BarcaError> {
        block_on(async {
            let mut rows = self
                .connection
                .query(
                    "SELECT output FROM outputs WHERE id=?1",
                    params![id.as_bytes()],
                )
                .await
                .map_err(error)?;
            rows.next()
                .await
                .map_err(error)?
                .map(|row| decode(&row.get::<Vec<u8>>(0).map_err(error)?))
                .transpose()
        })
    }

    /// Visit a node's outputs in display-ID order, holding one decoded reference at a time.
    pub fn visit(
        &self,
        base: &str,
        mut visit: impl FnMut(&str, OutputRef) -> Result<(), BarcaError>,
    ) -> Result<(), BarcaError> {
        block_on(async {
            let mut rows = self
                .connection
                .query(
                    "SELECT id,output FROM outputs WHERE base=?1 ORDER BY id",
                    params![base.as_bytes()],
                )
                .await
                .map_err(error)?;
            while let Some(row) = rows.next().await.map_err(error)? {
                let id = row.get::<Vec<u8>>(0).map_err(error)?;
                visit(
                    std::str::from_utf8(&id).map_err(error)?,
                    decode(&row.get::<Vec<u8>>(1).map_err(error)?)?,
                )?;
            }
            Ok(())
        })
    }
}

impl barca_compile::dispatch::OutputReader for RunOutputs {
    type Error = BarcaError;

    fn single(&self, id: &str) -> Result<Option<OutputRef>, BarcaError> {
        self.get(id)
    }

    fn visit_partitions(
        &self,
        base: &str,
        mut visit: impl FnMut(&str, &OutputRef),
    ) -> Result<(), BarcaError> {
        self.visit(base, |id, output| {
            if id != base {
                visit(id, &output);
            }
            Ok(())
        })
    }

    fn collected(&self, base: &str) -> Result<Vec<OutputRef>, BarcaError> {
        block_on(async {
            let mut rows = self
                .connection
                .query(
                    "SELECT output FROM outputs WHERE base=?1 AND id<>?1 ORDER BY name,id",
                    params![base.as_bytes()],
                )
                .await
                .map_err(error)?;
            let mut outputs = Vec::new();
            while let Some(row) = rows.next().await.map_err(error)? {
                outputs.push(decode(&row.get::<Vec<u8>>(0).map_err(error)?)?);
            }
            Ok(outputs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collected_outputs_match_dispatch_order_for_opaque_keys() {
        use barca_compile::dispatch::OutputReader;
        use std::collections::HashMap;
        let base = "p.py:source";
        let entries: HashMap<_, _> = ["a/b", "a_b", "a:b", "a\0b", "z", "a["]
            .into_iter()
            .map(|key| {
                (
                    format!("{base}[k={key}]"),
                    OutputRef {
                        path: key.into(),
                        format: "json".into(),
                        size_bytes: 1,
                        elapsed_seconds: None,
                        content_hash: Some(key.into()),
                    },
                )
            })
            .collect();
        let mut scratch = RunOutputs::new().unwrap();
        scratch
            .record(entries.iter().map(|(id, o)| (base, id.as_str(), o)))
            .unwrap();
        assert_eq!(
            scratch.collected(base).unwrap(),
            entries.collected(base).unwrap()
        );
        // The unpartitioned output for the same base is never a returned key.
        scratch
            .record([(base, base, entries.values().next().unwrap())])
            .unwrap();
        let mut visited = HashMap::new();
        scratch
            .visit_partitions(base, |id, output| {
                visited.insert(id.to_owned(), output.clone());
            })
            .unwrap();
        assert_eq!(visited, entries);
        for id in entries.keys() {
            assert_eq!(scratch.single(id).unwrap(), entries.single(id).unwrap());
        }
    }

    #[test]
    fn replacement_is_visible_to_aligned_and_collected_reads() {
        let mut store = RunOutputs::new().unwrap();
        let first = OutputRef {
            path: "pack#1+2.json".into(),
            format: "json".into(),
            size_bytes: u64::MAX,
            elapsed_seconds: Some(0.25),
            content_hash: Some("original".into()),
        };
        let replacement = OutputRef {
            content_hash: Some("updated".into()),
            ..first.clone()
        };
        let base = "dir[one]/p.py:a";
        let id = "dir[one]/p.py:a[k=a\0b]";
        store
            .record([
                (base, "z", &first),
                ("another", "other", &first),
                (base, id, &first),
            ])
            .unwrap();
        store.record([(base, id, &replacement)]).unwrap();
        // Failure after replacing one key must leave the previous window readable.
        block_on(store.connection.execute_batch(
            "CREATE TRIGGER fail_window BEFORE INSERT ON outputs WHEN NEW.id = CAST('bad' AS BLOB)
             BEGIN SELECT RAISE(ABORT, 'failed write'); END;",
        ))
        .unwrap();
        assert!(
            store
                .record([(base, id, &first), (base, "bad", &first)])
                .is_err()
        );
        assert_eq!(store.get(id).unwrap(), Some(replacement.clone()));
        assert_eq!(store.get("missing").unwrap(), None);
        let mut seen = Vec::new();
        store
            .visit(base, |id, output| {
                seen.push((id.to_owned(), output));
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, [(id.to_owned(), replacement), ("z".into(), first)]);
    }
}
