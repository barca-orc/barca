//! Disposable observations for a dry-run prediction that may retry with another key strategy.
//!
//! Only references and sensor revisions are stored here, never sensor result bodies. One
//! private SQLite file uses a 128 KiB cache with mmap disabled. No map of all observations
//! remains in memory. Empty replays open nothing; the last owner removes the directory.

use barca_model::BarcaError;
use barca_model::step_result::OutputRef;
use futures::executor::block_on;
use serde::{Deserialize, Serialize};

/// What one sensor returned during this dry run. Its output remains owned by the poller.
#[derive(Clone)]
pub struct PolledSensor {
    /// Freshness revision folded into readers' run hashes.
    pub revision: String,
    /// A scratch output, or the recorded output reused by a no-change observation.
    pub output: OutputRef,
    /// Time spent in the sensor function.
    pub seconds: f64,
}

// OutputRef deliberately omits content_hash from public JSON. Replay is internal and
// must preserve it too, so its private record carries that field explicitly.
#[derive(Serialize, Deserialize)]
struct StoredSensor {
    revision: String,
    output: OutputRef,
    output_hash: Option<String>,
    seconds: f64,
}

impl From<&PolledSensor> for StoredSensor {
    fn from(sensor: &PolledSensor) -> Self {
        Self {
            revision: sensor.revision.clone(),
            output: sensor.output.clone(),
            output_hash: sensor.output.content_hash.clone(),
            seconds: sensor.seconds,
        }
    }
}

impl From<StoredSensor> for PolledSensor {
    fn from(mut sensor: StoredSensor) -> Self {
        sensor.output.content_hash = sensor.output_hash;
        Self {
            revision: sensor.revision,
            output: sensor.output,
            seconds: sensor.seconds,
        }
    }
}

struct State {
    connection: libsql::Connection,
    _directory: tempfile::TempDir,
}

#[derive(Default)]
pub struct Replay {
    state: Option<State>,
}

fn scratch(error: impl std::fmt::Display) -> BarcaError {
    BarcaError::Other(format!("sensor replay scratch: {error}"))
}

impl Replay {
    pub fn get(&self, id: &str) -> Result<Option<Result<PolledSensor, String>>, BarcaError> {
        let Some(state) = &self.state else {
            return Ok(None);
        };
        block_on(async {
            let mut rows = state
                .connection
                .query(
                    "SELECT observation FROM observations WHERE id = ?1",
                    [id.as_bytes().to_vec()],
                )
                .await
                .map_err(scratch)?;
            let Some(row) = rows.next().await.map_err(scratch)? else {
                return Ok(None);
            };
            let bytes = row.get::<Vec<u8>>(0).map_err(scratch)?;
            let observation: Result<StoredSensor, String> =
                serde_json::from_slice(&bytes).map_err(scratch)?;
            Ok(Some(observation.map(PolledSensor::from)))
        })
    }

    pub fn insert(
        &mut self,
        id: &str,
        observation: &Result<PolledSensor, String>,
    ) -> Result<(), BarcaError> {
        let record = observation
            .as_ref()
            .map(StoredSensor::from)
            .map_err(Clone::clone);
        let bytes = serde_json::to_vec(&record).map_err(scratch)?;
        if self.state.is_none() {
            let directory = tempfile::tempdir()?;
            let database = block_on(
                libsql::Builder::new_local(directory.path().join("observations.db")).build(),
            )
            .map_err(scratch)?;
            let connection = database.connect().map_err(scratch)?;
            block_on(connection.execute_batch(
                "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-128; \
                 PRAGMA mmap_size=0; PRAGMA temp_store=FILE; \
                 CREATE TABLE observations (id BLOB PRIMARY KEY, observation BLOB NOT NULL) WITHOUT ROWID;",
            )).map_err(scratch)?;
            self.state = Some(State {
                connection,
                _directory: directory,
            });
        }
        block_on(
            self.state
                .as_ref()
                .expect("opened above")
                .connection
                .execute(
                    "INSERT OR REPLACE INTO observations VALUES (?1, ?2)",
                    libsql::params![id.as_bytes().to_vec(), bytes],
                ),
        )
        .map_err(scratch)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn observations_are_disk_backed_and_preserve_failures_and_byte_keys() {
        let mut replay = Replay::default();
        assert!(replay.get("missing").unwrap().is_none());
        assert!(replay.state.is_none());
        for i in 0..10_000 {
            let observation = Ok(PolledSensor {
                revision: format!("revision-{i}"),
                output: OutputRef {
                    path: format!("artifact-{i}"),
                    format: "json".into(),
                    size_bytes: i,
                    elapsed_seconds: None,
                    content_hash: Some(format!("hash-{i}")),
                },
                seconds: 0.25,
            });
            replay
                .insert(&format!("sensor[k={i}\0tail]"), &observation)
                .unwrap();
        }
        replay
            .insert("sensor[k=9\0other]", &Err("sensor failed".into()))
            .unwrap();
        for i in [0, 4096, 9999] {
            let found = replay
                .get(&format!("sensor[k={i}\0tail]"))
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(found.revision, format!("revision-{i}"));
            assert_eq!(found.output.size_bytes, i);
            assert_eq!(found.seconds, 0.25);
            assert_eq!(found.output.content_hash, Some(format!("hash-{i}")));
        }
        assert_eq!(
            replay
                .get("sensor[k=9\0other]")
                .unwrap()
                .unwrap()
                .err()
                .as_deref(),
            Some("sensor failed")
        );
        assert!(replay.get("sensor[k=9]").unwrap().is_none());
        let state = replay.state.as_ref().unwrap();
        let path = state._directory.path().to_path_buf();
        let mut rows = state
            .connection
            .query("PRAGMA cache_size", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            -128
        );
        drop(rows);
        drop(replay);
        assert!(!path.exists());
    }

    #[test]
    fn replay_corruption_is_not_a_missing_observation() {
        let mut replay = Replay::default();
        replay.insert("sensor", &Err("failed".into())).unwrap();
        block_on(replay.state.as_ref().unwrap().connection.execute(
            "UPDATE observations SET observation = ?1",
            [b"invalid JSON".to_vec()],
        ))
        .unwrap();
        assert!(replay.get("sensor").is_err());
    }
}
