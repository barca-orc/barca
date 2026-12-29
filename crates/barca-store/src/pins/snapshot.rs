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
    /// The nodes held for this request only ([`Snapshot::give`]), which no `barca unpin` lifts.
    seeded: std::collections::HashMap<String, Seeded>,
}

/// Why a request holds a node that no recorded pin holds (`barca evaluate`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seeded {
    /// The caller supplied its value.
    Given,
    /// An input outside what the request computes, read at the result the project recorded.
    Recorded,
}

/// A node a request holds at an artifact of its own choosing, for this request only.
#[derive(Debug, Clone)]
pub struct Seed {
    pub node_id: String,
    pub run_hash: String,
    /// What is read in its place. Its `content_hash` is hashed by readers that fold it.
    pub output: OutputRef,
    pub kind: Seeded,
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

    /// Hold `seed.node_id` at `seed.output` in this snapshot only, in place of any recorded
    /// pin on it. Nothing is written to project metadata.
    pub fn give(&mut self, seed: &Seed) -> Result<(), BarcaError> {
        let fresh = self.disk.is_none();
        let pin = AssetPin {
            node_id: seed.node_id.clone(),
            run_hash: seed.run_hash.clone(),
            pinned_at: String::new(),
            pinned_by: None,
            reason: None,
            run_id: None,
            upload: None,
        };
        if !fresh {
            let disk = self.disk.as_ref().expect("checked above");
            block_on(disk.connection.execute(
                "DELETE FROM pins WHERE id = ?1",
                [pin.node_id.as_bytes().to_vec()],
            ))
            .map_err(scratch)?;
        }
        self.insert(pin.clone())?;
        if fresh {
            // `insert` opened the scratch inside the transaction `read` commits.
            let disk = self.disk.as_ref().expect("opened by insert");
            block_on(disk.connection.execute_batch("COMMIT")).map_err(scratch)?;
        }
        let disk = self.disk.as_ref().expect("opened by insert");
        let observed = Observed {
            output: seed.output.clone(),
            digest: seed.output.content_hash.clone(),
        };
        block_on(disk.connection.execute(
            "INSERT OR REPLACE INTO observed VALUES (?1, ?2, ?3)",
            libsql::params![
                pin.node_id.as_bytes().to_vec(),
                pin.run_hash.as_bytes().to_vec(),
                serde_json::to_vec(&observed).map_err(scratch)?
            ],
        ))
        .map_err(scratch)?;
        self.seeded.insert(pin.node_id, seed.kind);
        Ok(())
    }

    /// Why this request holds `id`, when [`Snapshot::give`] did and no recorded pin does.
    pub fn seeded(&self, id: &str) -> Option<Seeded> {
        self.seeded.get(id).copied()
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

    fn seed(id: &str, hash: &str, path: &str, kind: Seeded) -> Seed {
        Seed {
            node_id: id.into(),
            run_hash: hash.into(),
            output: OutputRef {
                path: path.into(),
                format: "json".into(),
                size_bytes: 1,
                elapsed_seconds: None,
                content_hash: Some(format!("{hash}-digest")),
            },
            kind,
        }
    }

    #[tokio::test]
    async fn a_given_node_is_held_in_the_snapshot_only_and_replaces_a_recorded_pin() {
        // Into a roster with no recorded pin.
        let mut empty = Snapshot::default();
        empty
            .give(&seed("p.py:a", "one", "a.json", Seeded::Given))
            .unwrap();
        let pin = empty.get("p.py:a").unwrap().unwrap();
        assert_eq!(pin.run_hash, "one");
        let output = empty.materialization(&pin).unwrap().unwrap();
        assert_eq!(output.path, "a.json");
        assert_eq!(output.content_hash.as_deref(), Some("one-digest"));
        assert_eq!(empty.seeded("p.py:a"), Some(Seeded::Given));
        assert_eq!(empty.seeded("p.py:b"), None);
        assert!(!empty.is_empty());

        // Over a recorded pin, and given twice: the last one is read.
        let database = libsql::Builder::new_local(":memory:")
            .build()
            .await
            .unwrap();
        let connection = database.connect().unwrap();
        connection.execute_batch("CREATE TABLE asset_pins (node_id TEXT PRIMARY KEY, run_hash TEXT, pinned_at TEXT, pinned_by TEXT, reason TEXT); INSERT INTO asset_pins VALUES ('p.py:a', 'recorded', 'when', NULL, 'why'), ('p.py:c', 'kept', 'when', NULL, NULL);").await.unwrap();
        let mut snapshot = Snapshot::read(&connection).await.unwrap();
        snapshot
            .give(&seed("p.py:a", "one", "a.json", Seeded::Recorded))
            .unwrap();
        snapshot
            .give(&seed("p.py:a", "two", "b.json", Seeded::Given))
            .unwrap();
        let pin = snapshot.get("p.py:a").unwrap().unwrap();
        assert_eq!(pin.run_hash, "two");
        assert_eq!(
            snapshot.materialization(&pin).unwrap().unwrap().path,
            "b.json"
        );
        assert_eq!(snapshot.seeded("p.py:a"), Some(Seeded::Given));
        assert_eq!(snapshot.get("p.py:c").unwrap().unwrap().run_hash, "kept");
        assert_eq!(snapshot.seeded("p.py:c"), None);
        // The project's own table is untouched.
        let mut rows = connection
            .query(
                "SELECT run_hash FROM asset_pins WHERE node_id = 'p.py:a'",
                (),
            )
            .await
            .unwrap();
        let recorded: String = rows.next().await.unwrap().unwrap().get(0).unwrap();
        assert_eq!(recorded, "recorded");
    }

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
