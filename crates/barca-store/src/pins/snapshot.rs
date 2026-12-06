//! A command-consistent pin roster with point reads and a bounded SQLite page cache.
use barca_db::db::{self, AssetPin};
use barca_model::BarcaError;
use futures::executor::block_on;

struct Disk {
    connection: libsql::Connection,
    _directory: tempfile::TempDir,
}

/// Immutable policy evidence. Copying the roster reads one metadata snapshot; subsequent
/// operator changes affect the next command. An empty roster allocates no scratch database.
#[derive(Default)]
pub struct Snapshot {
    disk: Option<Disk>,
}

fn scratch(error: impl std::fmt::Display) -> BarcaError {
    BarcaError::Other(format!("pin snapshot scratch: {error}"))
}

impl Snapshot {
    /// Whether the captured roster has no pins.
    pub fn is_empty(&self) -> bool {
        self.disk.is_none()
    }

    /// Read pins through their metadata owner, retaining rows only on disposable disk.
    pub async fn read(connection: &libsql::Connection) -> Result<Self, BarcaError> {
        let mut snapshot = Self::default();
        db::visit_pins(connection, |pin| snapshot.insert(pin)).await?;
        if let Some(disk) = &snapshot.disk {
            block_on(disk.connection.execute_batch("COMMIT")).map_err(scratch)?;
        }
        Ok(snapshot)
    }

    fn insert(&mut self, pin: AssetPin) -> Result<(), BarcaError> {
        if self.disk.is_none() {
            let directory = tempfile::tempdir()?;
            let database =
                block_on(libsql::Builder::new_local(directory.path().join("pins.db")).build())
                    .map_err(scratch)?;
            let connection = database.connect().map_err(scratch)?;
            block_on(connection.execute_batch(
                "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-128; \
                 PRAGMA mmap_size=0; PRAGMA temp_store=FILE; \
                 CREATE TABLE pins (id BLOB PRIMARY KEY, pin BLOB NOT NULL) WITHOUT ROWID; BEGIN;",
            ))
            .map_err(scratch)?;
            self.disk = Some(Disk {
                connection,
                _directory: directory,
            });
        }
        block_on(
            self.disk
                .as_ref()
                .expect("opened above")
                .connection
                .execute(
                    "INSERT INTO pins VALUES (?1, ?2)",
                    libsql::params![
                        pin.node_id.as_bytes().to_vec(),
                        serde_json::to_vec(&pin).map_err(scratch)?
                    ],
                ),
        )
        .map_err(scratch)?;
        Ok(())
    }

    /// The exact chosen pin, or absence. Scratch failures are errors, never policy misses.
    pub fn get(&self, id: &str) -> Result<Option<AssetPin>, BarcaError> {
        let Some(disk) = &self.disk else {
            return Ok(None);
        };
        let mut rows = block_on(disk.connection.query(
            "SELECT pin FROM pins WHERE id = ?1",
            [id.as_bytes().to_vec()],
        ))
        .map_err(scratch)?;
        let Some(row) = block_on(rows.next()).map_err(scratch)? else {
            return Ok(None);
        };
        let bytes: Vec<u8> = row.get(0).map_err(scratch)?;
        Ok(Some(serde_json::from_slice(&bytes).map_err(scratch)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn snapshot_retains_chosen_versions_and_removes_its_scratch() {
        let database = libsql::Builder::new_local(":memory:")
            .build()
            .await
            .unwrap();
        let connection = database.connect().unwrap();
        let empty = Snapshot::read(&connection).await.unwrap();
        assert!(empty.disk.is_none());
        assert!(empty.get("absent").unwrap().is_none());
        connection.execute_batch("CREATE TABLE asset_pins (node_id TEXT PRIMARY KEY, run_hash TEXT, pinned_at TEXT, pinned_by TEXT, reason TEXT); BEGIN;").await.unwrap();
        for ordinal in 0..10_000 {
            connection
                .execute(
                    "INSERT INTO asset_pins VALUES (?1, 'chosen', 'when', NULL, 'why')",
                    [format!("node[k={ordinal}]")],
                )
                .await
                .unwrap();
        }
        connection.execute_batch("COMMIT").await.unwrap();
        let snapshot = Snapshot::read(&connection).await.unwrap();
        connection
            .execute_batch("UPDATE asset_pins SET run_hash = 'replacement'")
            .await
            .unwrap();
        for ordinal in [0, 4095, 4096, 9999] {
            let pin = snapshot
                .get(&format!("node[k={ordinal}]"))
                .unwrap()
                .unwrap();
            assert_eq!(pin.run_hash, "chosen");
            assert_eq!(pin.reason.as_deref(), Some("why"));
        }
        assert!(snapshot.get("node[k=10000]").unwrap().is_none());
        let directory = snapshot
            .disk
            .as_ref()
            .unwrap()
            ._directory
            .path()
            .to_path_buf();
        assert!(directory.exists());
        snapshot
            .disk
            .as_ref()
            .unwrap()
            .connection
            .execute_batch("DROP TABLE pins")
            .await
            .unwrap();
        assert!(snapshot.get("node[k=0]").is_err());
        drop(snapshot);
        assert!(!directory.exists());
    }
}
