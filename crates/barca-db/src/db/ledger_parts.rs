//! `ledger_parts`: on a server, the requests of a run another machine is posting in parts
//! (`POST /ledger/runs` with `partial`) that were recorded, until the run's last request
//! records the run (#1357). A row means "this run is not recorded yet": the last request is
//! checked against the rows, the read models leave the run's step rows out of what they list
//! by run, and the rows are deleted in the transaction that records the run. A run whose
//! client never sends the last request keeps its rows.
//!
//! A run with a row in `runs` is recorded whatever this table says. A server of 0.63.7 or
//! earlier, run on the database for a while (a downgrade), records a run without deleting
//! its rows here: the read models ignore such rows ([`NOT_UNFINISHED`]) and the next request
//! that records a run deletes them ([`finish_recorded`]).

use libsql::Connection;

pub(crate) const CREATE: &str = "CREATE TABLE IF NOT EXISTS ledger_parts (
    run_id TEXT NOT NULL,
    part INTEGER NOT NULL,
    steps INTEGER NOT NULL,
    created_at TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (run_id, part)
)";

/// `AND` this to a query over `materializations` to leave out the step rows of a run that is
/// still being posted: its id names no run yet. Rows here of a run that is recorded are
/// stale (see the module) and hide nothing.
pub(crate) const NOT_UNFINISHED: &str = "(run_id IS NULL \
     OR run_id NOT IN (SELECT run_id FROM ledger_parts) \
     OR run_id IN (SELECT run_id FROM runs))";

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

/// The requests before the last one that the server does not hold.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Missing {
    /// How many of the requests 1 to `last - 1` are not held.
    pub(crate) count: u32,
    /// The lowest of them, at most [`MISSING_NAMED`].
    pub(crate) first: Vec<u32>,
}

/// How many missing requests a refusal names; the rest are counted.
pub(crate) const MISSING_NAMED: usize = 5;

impl Missing {
    fn add(&mut self, from: u32, to: u32) {
        self.count += to - from;
        let room = MISSING_NAMED - self.first.len();
        self.first.extend((from..to).take(room));
    }

    /// `request 2`, `requests 1, 2`, or `1999999 requests (the first are 1, 2, 3, 4, 5)`.
    pub(crate) fn describe(&self) -> String {
        let named: Vec<String> = self.first.iter().map(u32::to_string).collect();
        let named = named.join(", ");
        match self.count as usize {
            1 => format!("request {named}"),
            n if n <= self.first.len() => format!("requests {named}"),
            n => format!("{n} requests (the first are {named})"),
        }
    }
}

/// Which of the numbered requests 1 to `last - 1` of `run_id` are not held. One pass over the
/// rows held, which are at most as many as the requests the server recorded: the work does
/// not grow with `last`, a number the client chose.
pub(crate) async fn missing_before(
    conn: &Connection,
    run_id: &str,
    last: u32,
) -> Result<Missing, libsql::Error> {
    let mut rows = conn
        .query(
            "SELECT part FROM ledger_parts WHERE run_id = ?1 AND part > 0 AND part < ?2 \
             ORDER BY part",
            libsql::params![run_id, i64::from(last)],
        )
        .await?;
    let mut missing = Missing::default();
    // The lowest number not yet accounted for.
    let mut next = 1;
    while let Some(row) = rows.next().await? {
        let Ok(held) = u32::try_from(row.get::<i64>(0)?) else {
            continue;
        };
        if held > next {
            missing.add(next, held);
        }
        next = held + 1;
    }
    if last > next {
        missing.add(next, last);
    }
    Ok(missing)
}

/// The run `run_id` is recorded: it is no longer unfinished.
pub(crate) async fn finish(conn: &Connection, run_id: &str) -> Result<u64, libsql::Error> {
    conn.execute("DELETE FROM ledger_parts WHERE run_id = ?1", [run_id])
        .await
}

/// [`finish`] for `run_id`, which this request recorded, and for every other run that is
/// recorded and still has rows: one a release without this table recorded (see the module).
/// A scan of this table, which holds the requests of the runs being posted now.
pub(crate) async fn finish_recorded(conn: &Connection, run_id: &str) -> Result<u64, libsql::Error> {
    conn.execute(
        "DELETE FROM ledger_parts WHERE run_id = ?1 OR run_id IN (SELECT run_id FROM runs)",
        [run_id],
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;
    use crate::recording::{PostRefused, record_post};
    use barca_model::ledger_post::LedgerPost;

    /// One failed step `node` of the client run `run`, as request `part` of it.
    fn request(run: &str, node: &str, partial: bool, part: Option<u32>) -> LedgerPost {
        let post = serde_json::json!({
            "run": {"run_id": run, "command": "get", "status": "failed",
                    "started_at": "2026-10-20 12:00:00"},
            "steps": [{"node_id": node, "run_hash": "h", "status": "failed", "error": "boom"}],
        });
        let mut post: LedgerPost = serde_json::from_value(post).unwrap();
        post.partial = partial;
        post.part = part;
        post
    }

    async fn database() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.db").display().to_string();
        db::init_db(&path).await.unwrap();
        (dir, path)
    }

    async fn parts_rows(path: &str, run_id: &str) -> i64 {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(path).await.unwrap();
        let mut rows = conn
            .query(
                "SELECT COUNT(*) FROM ledger_parts WHERE run_id = ?1",
                [run_id],
            )
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }

    /// #1357: what the refusal of a last request reads is the rows held, whatever number the
    /// request carries: the largest `u32` answers at once, naming five requests and a count.
    #[tokio::test]
    async fn the_missing_requests_are_read_from_the_rows_held_not_counted_to_the_last() {
        db::isolate_thread();
        let (_dir, path) = database().await;
        for part in [1, 3, 4, 9] {
            let held = request("c-1", &format!("p.py:s{part}"), true, Some(part));
            record_post(&path, &held).await.unwrap().unwrap();
        }
        let started = std::time::Instant::now();
        for (last, says) in [
            (2, None),
            (3, Some("does not hold request 2 of it")),
            (7, Some("does not hold requests 2, 5, 6 of it")),
            (9, Some("does not hold requests 2, 5, 6, 7, 8 of it")),
            (
                12,
                Some("does not hold 7 requests (the first are 2, 5, 6, 7, 8) of it"),
            ),
            (
                u32::MAX,
                Some("does not hold 4294967290 requests (the first are 2, 5, 6, 7, 8) of it"),
            ),
        ] {
            // Another client run for the one that is recorded, so the others stay unfinished.
            let run = if says.is_some() { "c-1" } else { "c-2" };
            if says.is_none() {
                let first = request(run, "p.py:first", true, Some(1));
                record_post(&path, &first).await.unwrap().unwrap();
            }
            let answer = record_post(&path, &request(run, "p.py:last", false, Some(last)))
                .await
                .unwrap();
            match (answer, says) {
                (Ok(_), None) => {}
                (Err(PostRefused::PartsMissing(message)), Some(says)) => {
                    assert!(message.contains(says), "{message}");
                    assert!(message.len() < 400, "{message}");
                }
                (other, _) => panic!("request {last}: {other:?}"),
            }
        }
        assert!(started.elapsed() < std::time::Duration::from_secs(20));
        // A refusal recorded nothing: the four requests are still what is held.
        assert_eq!(
            parts_rows(&path, &request("c-1", "", true, None).server_run_id()).await,
            4
        );
    }

    /// A server of 0.63.7 run on the database for a while (a downgrade) records a run whose
    /// numbered requests this release began, and leaves their `ledger_parts` rows. The run
    /// is recorded: its steps are listed and counted, and the rows go with the next request
    /// that records a run. (A request naming this run is answered before `record_post`, by
    /// `recorded_post`, which writes nothing; `record_post` meets one only when two requests
    /// finish the run at once, and deletes the rows then.)
    #[tokio::test]
    async fn the_parts_rows_an_earlier_release_left_of_a_recorded_run_hide_nothing() {
        db::isolate_thread();
        let (_dir, path) = database().await;
        let node = "p.py:asset";
        let first = request("c-1", node, true, Some(1));
        let run_id = first.server_run_id();
        record_post(&path, &first).await.unwrap().unwrap();
        let unfinished = db::get_asset_stats(&path, node).await.unwrap();
        assert_eq!(unfinished.total_runs, 0);
        assert!(unfinished.recent_runs.is_empty());

        // What 0.63.7 does with the last request: the run row and the step, and nothing to
        // a table it does not know.
        let last = request("c-1", "p.py:other", false, Some(2));
        let leave_rows = |path: String, run_id: String| async move {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&path).await.unwrap();
            record(&conn, &run_id, 1, 1).await.unwrap();
        };
        record_post(&path, &last).await.unwrap().unwrap();
        leave_rows(path.clone(), run_id.clone()).await;
        assert_eq!(parts_rows(&path, &run_id).await, 1);

        let recorded = db::get_asset_stats(&path, node).await.unwrap();
        assert_eq!(recorded.total_runs, 1);
        assert_eq!(recorded.recent_runs.len(), 1);
        assert_eq!(
            recorded.recent_runs[0].run_id.as_deref(),
            Some(run_id.as_str())
        );

        // The request that records any other run clears them...
        let other = request("c-2", "p.py:third", false, None);
        record_post(&path, &other).await.unwrap().unwrap();
        assert_eq!(parts_rows(&path, &run_id).await, 0);
        assert_eq!(
            db::get_asset_stats(&path, node).await.unwrap().total_runs,
            1
        );
        // ...and so does `record_post` for a request of the run itself.
        leave_rows(path.clone(), run_id.clone()).await;
        record_post(&path, &last).await.unwrap().unwrap();
        assert_eq!(parts_rows(&path, &run_id).await, 0);
    }
}
