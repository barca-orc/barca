//! `ledger_parts`: on a server, the requests of a run another machine is posting in parts
//! (`POST /ledger/runs` with `partial`) that were recorded, until the run's last request
//! records the run (#1357). A row means "this run is not recorded yet": the last request is
//! checked against the rows, the read models leave the run's step rows out of what they list
//! by run, and the rows are deleted in the transaction that records the run. A run whose
//! client never sends the last request keeps its rows.

use libsql::Connection;

pub(crate) const CREATE: &str = "CREATE TABLE IF NOT EXISTS ledger_parts (
    run_id TEXT NOT NULL,
    part INTEGER NOT NULL,
    steps INTEGER NOT NULL,
    created_at TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (run_id, part)
)";

/// `AND` this to a query over `materializations` to leave out the step rows of a run that is
/// still being posted: its id names no run yet.
pub(crate) const NOT_UNFINISHED: &str =
    "(run_id IS NULL OR run_id NOT IN (SELECT run_id FROM ledger_parts))";

/// Whether this database has the table: one read as it is, written by an earlier release,
/// does not.
pub(crate) async fn has_table(conn: &Connection) -> Result<bool, libsql::Error> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'ledger_parts'",
            (),
        )
        .await?;
    let found = rows.next().await?.is_some();
    while rows.next().await?.is_some() {}
    Ok(found)
}

/// Record that request `part` of the unfinished run `run_id` was recorded, with `steps` step
/// rows. `part` is 0 for a request that does not say which it is (a client of 0.63.7 or
/// earlier). A request recorded again replaces its row.
pub(crate) async fn record(
    conn: &Connection,
    run_id: &str,
    part: u32,
    steps: usize,
) -> Result<u64, libsql::Error> {
    conn.execute(
        "INSERT INTO ledger_parts (run_id, part, steps) VALUES (?1, ?2, ?3) \
         ON CONFLICT(run_id, part) DO UPDATE SET steps = excluded.steps",
        libsql::params![run_id, i64::from(part), steps as i64],
    )
    .await
}

/// The numbered requests of `run_id` that were recorded, ascending.
pub(crate) async fn recorded(conn: &Connection, run_id: &str) -> Result<Vec<u32>, libsql::Error> {
    let mut rows = conn
        .query(
            "SELECT part FROM ledger_parts WHERE run_id = ?1 AND part > 0 ORDER BY part",
            [run_id],
        )
        .await?;
    let mut parts = Vec::new();
    while let Some(row) = rows.next().await? {
        parts.push(u32::try_from(row.get::<i64>(0)?).unwrap_or(u32::MAX));
    }
    Ok(parts)
}

/// The run `run_id` is recorded: it is no longer unfinished.
pub(crate) async fn finish(conn: &Connection, run_id: &str) -> Result<u64, libsql::Error> {
    conn.execute("DELETE FROM ledger_parts WHERE run_id = ?1", [run_id])
        .await
}
