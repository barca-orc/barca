//! `ledger_refreshes`: on a server, the step ids a refresh on another machine named
//! (`POST /ledger/refresh`) and has not posted yet (#1381). A row means "the post of client
//! run `run_id` replaces what the ledger holds for `node_id`": the refresh computes the step
//! again and puts its copy in the store, so a result that reached the ledger between the
//! refresh and that post (a post that was waiting on some machine, or another machine's
//! run) is not the store's object any more. The rows are deleted in the transaction that
//! records the run, and by the next refresh once they are [`KEPT_DAYS`] old: a refresh whose
//! run is never posted (it was killed) leaves them until then.

use libsql::Connection;

pub(crate) const CREATE: &str = "CREATE TABLE IF NOT EXISTS ledger_refreshes (
    run_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    created_at TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (run_id, node_id)
) WITHOUT ROWID";

/// How long the step ids of a refresh whose run was never posted are kept.
pub(crate) const KEPT_DAYS: u32 = 30;

/// Record that the refresh of client run `run_id` named `nodes_json` (a JSON array of step
/// ids). Naming one again changes nothing.
pub(crate) async fn record(
    conn: &Connection,
    run_id: &str,
    nodes_json: &str,
) -> Result<u64, libsql::Error> {
    conn.execute(
        "INSERT OR IGNORE INTO ledger_refreshes (run_id, node_id) \
         SELECT ?1, value FROM json_each(?2)",
        [run_id, nodes_json],
    )
    .await
}

/// Whether the refresh of client run `run_id` named `node_id` (the primary key).
pub(crate) async fn names(
    conn: &Connection,
    run_id: &str,
    node_id: &str,
) -> Result<bool, libsql::Error> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM ledger_refreshes WHERE run_id = ?1 AND node_id = ?2",
            [run_id, node_id],
        )
        .await?;
    let found = rows.next().await?.is_some();
    while rows.next().await?.is_some() {}
    Ok(found)
}

/// The client run `run_id` is recorded: its refresh replaces nothing more.
pub(crate) async fn finish(conn: &Connection, run_id: &str) -> Result<u64, libsql::Error> {
    conn.execute("DELETE FROM ledger_refreshes WHERE run_id = ?1", [run_id])
        .await
}

/// Drop the step ids of refreshes older than [`KEPT_DAYS`]. A scan of this table, which holds
/// the refreshes whose runs are working now.
pub(crate) async fn prune(conn: &Connection) -> Result<u64, libsql::Error> {
    conn.execute(
        &format!(
            "DELETE FROM ledger_refreshes WHERE created_at < datetime('now', '-{KEPT_DAYS} days')"
        ),
        (),
    )
    .await
}

#[cfg(test)]
mod tests {
    use crate::db;
    use crate::recording::{accept_refresh, record_post};
    use barca_model::ledger_post::LedgerPost;

    /// One request of the client run `run`: each `(node, digest)` a success under run hash `h`.
    fn request(run: &str, steps: &[(&str, &str)], partial: bool, part: Option<u32>) -> LedgerPost {
        let steps: Vec<_> = steps
            .iter()
            .map(|(node, digest)| {
                serde_json::json!({"node_id": node, "run_hash": "h", "status": "success",
                    "path": format!("/store/{node}/h.json"), "format": "json",
                    "size_bytes": 1, "digest": digest})
            })
            .collect();
        let post = serde_json::json!({
            "run": {"run_id": run, "command": "get", "status": "success",
                    "started_at": "2026-10-20 12:00:00"},
            "steps": steps,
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

    async fn one(path: &str, sql: &str, args: &[&str]) -> Option<String> {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(path).await.unwrap();
        let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
        let mut rows = conn.query(sql, args).await.unwrap();
        let found = rows.next().await.unwrap();
        found.and_then(|row| row.get::<String>(0).ok())
    }

    /// The digest the ledger answers with for `node`: its newest success that no refresh
    /// invalidated.
    async fn answer(path: &str, node: &str) -> Option<String> {
        one(
            path,
            "SELECT output_hash FROM materializations WHERE node_id = ?1 AND run_hash = 'h' \
             AND status = 'success' AND refresh_invalidated_by IS NULL ORDER BY id DESC LIMIT 1",
            &[node],
        )
        .await
    }

    async fn kept(path: &str, run: &str) -> String {
        one(
            path,
            "SELECT CAST(COUNT(*) AS TEXT) FROM ledger_refreshes WHERE run_id = ?1",
            &[run],
        )
        .await
        .unwrap()
    }

    fn ids(nodes: &[&str]) -> Vec<String> {
        nodes.iter().map(|n| n.to_string()).collect()
    }

    /// #1381: `get --refresh` sends this machine's waiting post, then the refresh, then its
    /// own post. The waiting post's rows are recorded after the refresh command started, and
    /// the refresh was compared with that time: they stayed valid and the refresh run's rows
    /// were dropped as held with other bytes. The rows here are dated later than any refresh
    /// (the ordering is in the data, not in how long a post takes).
    #[tokio::test]
    async fn a_refresh_invalidates_what_the_ledger_holds_whenever_it_was_recorded() {
        db::isolate_thread();
        let (_dir, path) = database().await;
        let (a, b) = ("p.py:noisy[k=a]", "p.py:noisy[k=b]");
        let waiting = request("waiting", &[(a, "old-a"), (b, "old-b")], false, None);
        record_post(&path, &waiting).await.unwrap().unwrap();
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&path).await.unwrap();
            conn.execute(
                "UPDATE materializations SET created_at = '2999-01-01 00:00:00'",
                (),
            )
            .await
            .unwrap();
        }
        // Only `a` is refreshed.
        accept_refresh(&path, "refresh", &ids(&[a])).await.unwrap();
        assert_eq!(answer(&path, a).await, None);
        assert_eq!(answer(&path, b).await.as_deref(), Some("old-b"));

        let post = request("refresh", &[(a, "new-a"), (b, "new-b")], false, None);
        let accepted = record_post(&path, &post).await.unwrap().unwrap();
        // `b` was not refreshed: the ledger keeps its row, as for any other post.
        assert_eq!(accepted.bytes_changed, [a, b]);
        assert_eq!(answer(&path, a).await.as_deref(), Some("new-a"));
        assert_eq!(answer(&path, b).await.as_deref(), Some("old-b"));
        assert_eq!(kept(&path, "refresh").await, "0");
    }

    /// A result that reaches the ledger between a refresh and the refresh run's post (another
    /// machine's run, or a post that was waiting somewhere) is replaced by that post: the
    /// refresh has overwritten the store's object since. A run sent in parts replaces in each.
    #[tokio::test]
    async fn a_result_recorded_between_a_refresh_and_its_post_is_replaced_by_the_post() {
        db::isolate_thread();
        let (_dir, path) = database().await;
        let (a, b, c) = ("p.py:noisy[k=a]", "p.py:noisy[k=b]", "p.py:other");
        accept_refresh(&path, "refresh", &ids(&[a, b]))
            .await
            .unwrap();
        assert_eq!(kept(&path, "refresh").await, "2");
        let other = request(
            "other",
            &[(a, "other-a"), (b, "other-b"), (c, "other-c")],
            false,
            None,
        );
        record_post(&path, &other).await.unwrap().unwrap();
        assert_eq!(answer(&path, a).await.as_deref(), Some("other-a"));

        let first = request("refresh", &[(a, "new-a")], true, Some(1));
        let accepted = record_post(&path, &first).await.unwrap().unwrap();
        assert_eq!(accepted.bytes_changed, [a]);
        assert_eq!(answer(&path, a).await.as_deref(), Some("new-a"));
        // The refresh still names `b` until the run is recorded.
        assert_eq!(answer(&path, b).await.as_deref(), Some("other-b"));
        assert_eq!(kept(&path, "refresh").await, "2");
        // The same request again (its answer was lost) adds nothing.
        record_post(&path, &first).await.unwrap().unwrap();

        let last = request("refresh", &[(b, "new-b"), (c, "new-c")], false, Some(2));
        let accepted = record_post(&path, &last).await.unwrap().unwrap();
        assert_eq!(accepted.bytes_changed, [b, c]);
        assert_eq!(answer(&path, b).await.as_deref(), Some("new-b"));
        // Not named by the refresh: the ledger keeps the row it held.
        assert_eq!(answer(&path, c).await.as_deref(), Some("other-c"));
        assert_eq!(kept(&path, "refresh").await, "0");
    }

    /// The waiting post was killed between its requests: the first is recorded before the
    /// refresh, and the rest arrives after it (sent by a later command, or still in flight).
    #[tokio::test]
    async fn a_post_killed_between_its_requests_does_not_outlive_the_refresh() {
        db::isolate_thread();
        let (_dir, path) = database().await;
        let (a, b) = ("p.py:noisy[k=a]", "p.py:noisy[k=b]");
        let first = request("waiting", &[(a, "old-a")], true, Some(1));
        record_post(&path, &first).await.unwrap().unwrap();
        accept_refresh(&path, "refresh", &ids(&[a, b]))
            .await
            .unwrap();
        assert_eq!(answer(&path, a).await, None);
        let rest = request("waiting", &[(b, "old-b")], false, Some(2));
        record_post(&path, &rest).await.unwrap().unwrap();
        assert_eq!(answer(&path, b).await.as_deref(), Some("old-b"));

        let post = request("refresh", &[(a, "new-a"), (b, "new-b")], false, None);
        record_post(&path, &post).await.unwrap().unwrap();
        assert_eq!(answer(&path, a).await.as_deref(), Some("new-a"));
        assert_eq!(answer(&path, b).await.as_deref(), Some("new-b"));
    }

    /// A refresh request delivered again after its run is recorded (a copy a proxy sent late)
    /// leaves the run's results, and every later one, as they are.
    #[tokio::test]
    async fn a_refresh_of_a_recorded_run_changes_nothing() {
        db::isolate_thread();
        let (_dir, path) = database().await;
        let a = "p.py:noisy[k=a]";
        accept_refresh(&path, "refresh", &ids(&[a])).await.unwrap();
        // Sent again before the run posted a first request of several: that request's row
        // is the run's own.
        let first = request("refresh", &[(a, "new-a")], true, Some(1));
        record_post(&path, &first).await.unwrap().unwrap();
        accept_refresh(&path, "refresh", &ids(&[a])).await.unwrap();
        assert_eq!(answer(&path, a).await.as_deref(), Some("new-a"));

        let last = request("refresh", &[("p.py:end", "end")], false, Some(2));
        record_post(&path, &last).await.unwrap().unwrap();
        accept_refresh(&path, "refresh", &ids(&[a])).await.unwrap();
        assert_eq!(answer(&path, a).await.as_deref(), Some("new-a"));
        assert_eq!(kept(&path, "refresh").await, "0");
    }

    /// The ids of a refresh whose run never posts are dropped by a later refresh.
    #[tokio::test]
    async fn the_ids_of_a_refresh_that_never_posts_are_dropped_after_a_while() {
        db::isolate_thread();
        let (_dir, path) = database().await;
        accept_refresh(&path, "killed", &ids(&["p.py:a", "p.py:b"]))
            .await
            .unwrap();
        accept_refresh(&path, "recent", &ids(&["p.py:a"]))
            .await
            .unwrap();
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&path).await.unwrap();
            conn.execute(
                "UPDATE ledger_refreshes SET created_at = datetime('now', '-31 days') \
                 WHERE run_id = 'killed'",
                (),
            )
            .await
            .unwrap();
        }
        assert_eq!(kept(&path, "killed").await, "2");
        accept_refresh(&path, "next", &ids(&["p.py:c"]))
            .await
            .unwrap();
        assert_eq!(kept(&path, "killed").await, "0");
        assert_eq!(kept(&path, "recent").await, "1");
        assert_eq!(kept(&path, "next").await, "1");
    }
}
