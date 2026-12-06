//! A command-consistent pin roster with point reads and a bounded SQLite page cache.
use barca_db::db::{self, AssetPin};
use barca_model::{BarcaError, step_result::OutputRef};
use futures::executor::block_on;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Observed {
    output: OutputRef,
    digest: Option<String>,
}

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
                 CREATE TABLE pins (id BLOB PRIMARY KEY, pin BLOB NOT NULL) WITHOUT ROWID; \
                 CREATE TABLE observed (id BLOB, hash BLOB, output BLOB NOT NULL, PRIMARY KEY(id, hash)) WITHOUT ROWID; BEGIN;",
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

    /// The first artifact reference observed for this pin, including its internal digest.
    /// Later windows use this evidence rather than consulting ordinary ledger authority.
    pub fn materialization(&self, pin: &AssetPin) -> Result<Option<OutputRef>, BarcaError> {
        let Some(disk) = &self.disk else {
            return Ok(None);
        };
        let mut rows = block_on(disk.connection.query(
            "SELECT output FROM observed WHERE id = ?1 AND hash = ?2",
            libsql::params![
                pin.node_id.as_bytes().to_vec(),
                pin.run_hash.as_bytes().to_vec()
            ],
        ))
        .map_err(scratch)?;
        let Some(row) = block_on(rows.next()).map_err(scratch)? else {
            return Ok(None);
        };
        let bytes: Vec<u8> = row.get(0).map_err(scratch)?;
        let mut observed: Observed = serde_json::from_slice(&bytes).map_err(scratch)?;
        observed.output.content_hash = observed.digest;
        Ok(Some(observed.output))
    }

    /// Keep the first chosen reference on private disk and return it even if another
    /// observation arrived in between. No project metadata is written.
    pub fn remember_materialization(
        &self,
        pin: &AssetPin,
        output: &OutputRef,
    ) -> Result<OutputRef, BarcaError> {
        let disk = self.disk.as_ref().ok_or_else(|| scratch("no pin roster"))?;
        let observed = Observed {
            output: output.clone(),
            digest: output.content_hash.clone(),
        };
        block_on(disk.connection.execute(
            "INSERT OR IGNORE INTO observed VALUES (?1, ?2, ?3)",
            libsql::params![
                pin.node_id.as_bytes().to_vec(),
                pin.run_hash.as_bytes().to_vec(),
                serde_json::to_vec(&observed).map_err(scratch)?
            ],
        ))
        .map_err(scratch)?;
        self.materialization(pin)?
            .ok_or_else(|| scratch("chosen materialization was not retained"))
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
        let pin = snapshot.get("node[k=4096]").unwrap().unwrap();
        assert!(snapshot.materialization(&pin).unwrap().is_none());
        let first = OutputRef {
            path: "first.json".into(),
            format: "json".into(),
            size_bytes: 7,
            elapsed_seconds: None,
            content_hash: Some("first-digest".into()),
        };
        assert_eq!(
            snapshot.remember_materialization(&pin, &first).unwrap(),
            first
        );
        let mut later = first.clone();
        later.path = "later.json".into();
        later.content_hash = Some("later-digest".into());
        assert_eq!(
            snapshot.remember_materialization(&pin, &later).unwrap(),
            first
        );
        assert_eq!(snapshot.materialization(&pin).unwrap(), Some(first));
        snapshot
            .disk
            .as_ref()
            .unwrap()
            .connection
            .execute_batch("DROP TABLE observed")
            .await
            .unwrap();
        assert!(snapshot.materialization(&pin).is_err());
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
