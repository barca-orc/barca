//! Reads and writes of `cost_estimates`, the measured-cost EWMA per node. `barca_run::persist`
//! writes finished exact estimates with progress and remaining/base estimates with the
//! terminal ledger. Exact history is read as each key is admitted.

use super::*;
use crate::db;
use libsql::Connection;

/// Replaces a node's estimate. Prepared once and rebound for each node (#460).
pub struct UpsertEstimate(db::Prepared);

impl UpsertEstimate {
    pub async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        db::prepare(
            conn,
            "INSERT INTO cost_estimates (node_id, base_id, estimate_seconds, cpu_seconds, max_rss_bytes, samples, memory_bytes, memory_samples, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, datetime('now'))
         ON CONFLICT(node_id) DO UPDATE SET
             estimate_seconds = ?3, cpu_seconds = ?4, max_rss_bytes = ?5,
             samples = ?6, memory_bytes = ?7, memory_samples = ?8, updated_at = datetime('now')",
        )
        .await
        .map(Self)
    }

    pub async fn run(
        &mut self,
        node_id: &str,
        base_id: &str,
        est: &barca_model::node_estimate::NodeEstimate,
    ) -> Result<u64, libsql::Error> {
        self.0
            .execute([
                node_id.to_string(),
                base_id.to_string(),
                est.estimate_seconds.to_string(),
                est.cpu_seconds.to_string(),
                est.max_rss_bytes.to_string(),
                est.samples.to_string(),
                est.memory_bytes.to_string(),
                est.memory_samples.to_string(),
            ])
            .await
    }
}

#[cfg(test)]
/// Load every persisted per-node cost estimate (run start — seeds the
/// in-memory `CostModel` so batch sizing starts pre-warmed).
pub(crate) async fn load_cost_estimates(
    db_path: &str,
) -> Result<Vec<(String, barca_model::node_estimate::NodeEstimate)>, BarcaError> {
    let _g = db_guard_for(db_path).await;
    let (_db, conn) = open_conn(db_path).await?;
    cost_estimates_on(&conn, None).await
}

pub async fn cost_estimates_for(
    conn: &libsql::Connection,
    ids: &[String],
) -> Result<Vec<(String, barca_model::node_estimate::NodeEstimate)>, BarcaError> {
    cost_estimates_on(conn, Some(ids)).await
}

pub(super) async fn cost_estimates_on(
    conn: &libsql::Connection,
    ids: Option<&[String]>,
) -> Result<Vec<(String, barca_model::node_estimate::NodeEstimate)>, BarcaError> {
    // A read command reads an earlier release's database before (or without) completing it, so
    // the memory columns (0.52, #1152) may not be there yet: read them as NULL, no estimate.
    let columns = if has_column(conn, "cost_estimates", "memory_bytes").await? {
        "SELECT node_id, estimate_seconds, cpu_seconds, max_rss_bytes, samples, memory_bytes, memory_samples FROM cost_estimates"
    } else {
        "SELECT node_id, estimate_seconds, cpu_seconds, max_rss_bytes, samples, NULL, NULL FROM cost_estimates"
    };
    let queries = match ids {
        None => vec![(columns.to_owned(), Vec::new())],
        Some(ids) => ids
            .chunks(IN_LIST_CHUNK)
            .map(|chunk| {
                let marks = (1..=chunk.len())
                    .map(|i| format!("?{i}"))
                    .collect::<Vec<_>>()
                    .join(",");
                (
                    format!("{columns} WHERE node_id IN ({marks})"),
                    chunk.to_vec(),
                )
            })
            .collect(),
    };
    let mut out = Vec::new();
    for (sql, params) in queries {
        let failed = |e| BarcaError::Db(format!("failed to query cost_estimates: {e}"));
        let mut rows = conn.query(&sql, params).await.map_err(failed)?;
        while let Some(row) = rows.next().await.map_err(failed)? {
            let node_id = row.get::<String>(0).unwrap_or_default();
            if node_id.is_empty() {
                continue;
            }
            out.push((
                node_id,
                barca_model::node_estimate::NodeEstimate {
                    estimate_seconds: row.get::<f64>(1).unwrap_or(0.0),
                    cpu_seconds: row.get::<f64>(2).unwrap_or(0.0),
                    max_rss_bytes: row.get::<i64>(3).unwrap_or(0).max(0) as u64,
                    samples: row.get::<i64>(4).unwrap_or(0).max(0) as u64,
                    // NULL on a row written before 0.52: no memory estimate yet. The
                    // high-water mark is not taken for one (#1152).
                    memory_bytes: row.get::<i64>(5).unwrap_or(0).max(0) as u64,
                    memory_samples: row.get::<i64>(6).unwrap_or(0).max(0) as u64,
                },
            ));
        }
    }
    Ok(out)
}

#[cfg(test)]
/// Upsert per-node cost estimates (run end — persists the EWMA so the next
/// run skips the cold-start probe entirely).
pub(crate) async fn upsert_cost_estimates(
    db_path: &str,
    estimates: &[(String, barca_model::node_estimate::NodeEstimate)],
) -> Result<(), BarcaError> {
    if estimates.is_empty() {
        return Ok(());
    }
    let _g = db_guard_for(db_path).await;
    let (_db, conn) = open_conn(db_path).await?;
    for (node_id, est) in estimates {
        let base = barca_model::StepId::parse(node_id).base_id().to_string();
        conn.execute(
            "INSERT INTO cost_estimates (node_id, base_id, estimate_seconds, cpu_seconds, max_rss_bytes, samples, memory_bytes, memory_samples, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, datetime('now'))
             ON CONFLICT(node_id) DO UPDATE SET
                 estimate_seconds = ?3, cpu_seconds = ?4, max_rss_bytes = ?5,
                 samples = ?6, memory_bytes = ?7, memory_samples = ?8, updated_at = datetime('now')",
            [
                node_id.clone(),
                base,
                est.estimate_seconds.to_string(),
                est.cpu_seconds.to_string(),
                est.max_rss_bytes.to_string(),
                est.samples.to_string(),
                est.memory_bytes.to_string(),
                est.memory_samples.to_string(),
            ],
        )
        .await
        .ok();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cost_estimates_round_trip_and_upsert() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.db").to_string_lossy().to_string();
        init_db(&db_path).await.unwrap();

        assert!(load_cost_estimates(&db_path).await.unwrap().is_empty());

        let est = |s: f64, n: u64| barca_model::node_estimate::NodeEstimate {
            estimate_seconds: s,
            cpu_seconds: s * 0.9,
            max_rss_bytes: 1024,
            samples: n,
            memory_bytes: 900,
            memory_samples: n,
        };
        upsert_cost_estimates(
            &db_path,
            &[
                ("f.py:fetch[t=A]".to_string(), est(0.25, 3)),
                ("f.py:report".to_string(), est(2.0, 1)),
            ],
        )
        .await
        .unwrap();

        let loaded = load_cost_estimates(&db_path).await.unwrap();
        assert_eq!(loaded.len(), 2);
        let fetch = loaded.iter().find(|(n, _)| n == "f.py:fetch[t=A]").unwrap();
        assert!((fetch.1.estimate_seconds - 0.25).abs() < 1e-9);
        assert_eq!(fetch.1.samples, 3);
        assert_eq!(fetch.1.max_rss_bytes, 1024);
        assert_eq!((fetch.1.memory_bytes, fetch.1.memory_samples), (900, 3));

        // Upsert overwrites the same node rather than inserting a duplicate.
        upsert_cost_estimates(&db_path, &[("f.py:report".to_string(), est(1.5, 2))])
            .await
            .unwrap();
        let loaded = load_cost_estimates(&db_path).await.unwrap();
        assert_eq!(loaded.len(), 2);
        let report = loaded.iter().find(|(n, _)| n == "f.py:report").unwrap();
        assert!((report.1.estimate_seconds - 1.5).abs() < 1e-9);
    }

    #[tokio::test]
    async fn a_table_without_the_memory_columns_reads_as_no_memory_estimate() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("old.db").to_string_lossy().to_string();
        let (_db, conn) = open_conn(&db_path).await.unwrap();
        // The table as releases before 0.52 created it, which a read command does not complete.
        conn.execute(
            "CREATE TABLE cost_estimates (node_id TEXT PRIMARY KEY, base_id TEXT NOT NULL, \
             estimate_seconds REAL NOT NULL, cpu_seconds REAL NOT NULL, \
             max_rss_bytes INTEGER NOT NULL, samples INTEGER NOT NULL, updated_at TEXT NOT NULL)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO cost_estimates VALUES ('f.py:a', 'f.py:a', 2.0, 1.5, 1024, 3, '')",
            (),
        )
        .await
        .unwrap();
        let loaded = cost_estimates_for(&conn, &["f.py:a".to_string()])
            .await
            .unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].1.samples, 3);
        assert_eq!(
            (loaded[0].1.memory_bytes, loaded[0].1.memory_samples),
            (0, 0)
        );
        assert!(cost_estimates_on(&conn, None).await.unwrap().len() == 1);
    }
}
