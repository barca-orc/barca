use super::{HISTORY_ROWS, StepHistory, SuccessRow, step_histories};
use crate::db::CacheReader;
use std::collections::HashMap;

/// What `step_histories` returned before #1009: every row of each id, newest first, the
/// first its latest and the first success its last. The oracle the seeks must agree with.
async fn every_row(cache: &CacheReader, ids: &[&str]) -> HashMap<String, StepHistory> {
    let list = serde_json::to_string(ids).unwrap();
    let mut rows = cache
        .conn()
        .query(
            "SELECT k.value, m.status, COALESCE(m.run_hash, ''), m.components \
             FROM json_each(?1) AS k JOIN materializations m ON m.node_id = k.value \
             ORDER BY k.key, m.id DESC",
            [list],
        )
        .await
        .unwrap();
    let mut out: HashMap<String, StepHistory> = HashMap::new();
    while let Some(row) = rows.next().await.unwrap() {
        let id = row.get::<String>(0).unwrap();
        let status = row.get::<String>(1).unwrap();
        let entry = out.entry(id).or_insert_with(|| StepHistory {
            latest_status: status.clone(),
            latest_run_hash: row.get::<String>(2).unwrap(),
            last_success: None,
        });
        if entry.last_success.is_none() && status == "success" {
            entry.last_success = Some(SuccessRow {
                run_hash: row.get::<String>(2).unwrap(),
                components: row.get::<String>(3).ok().filter(|c| !c.is_empty()),
            });
        }
    }
    out
}

async fn reader() -> (tempfile::TempDir, CacheReader) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    crate::db::init_db(&path).await.unwrap();
    let cache = CacheReader::open(&path).await.unwrap();
    (dir, cache)
}

/// One row: `(status, run hash, artifact path, components)`, empty for NULL.
type Row<'a> = (&'a str, &'a str, &'a str, &'a str);

/// One row of `node`.
async fn insert(cache: &CacheReader, node: &str, row: Row<'_>) {
    let (status, hash, path, components) = row;
    cache
        .conn()
        .execute(
            "INSERT INTO materializations (node_id, status, run_hash, artifact_path, \
             components) VALUES (?1, ?2, NULLIF(?3, ''), NULLIF(?4, ''), NULLIF(?5, ''))",
            [node, status, hash, path, components],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn the_newest_row_and_success_are_what_the_whole_history_says() {
    let (_dir, cache) = reader().await;
    // Each node's rows, oldest first.
    let cases: &[(&str, &[Row])] = &[
        (
            "p.py:ok",
            &[
                ("success", "h1", "/a/1", "{\"x\":\"1\"}"),
                ("success", "h2", "/a/2", "{\"x\":\"2\"}"),
            ],
        ),
        (
            "p.py:failing",
            &[
                ("success", "h1", "/a/1", "{}"),
                ("failed", "h2", "", ""),
                ("failed", "h2", "", ""),
            ],
        ),
        (
            "p.py:never",
            &[("failed", "h1", "", ""), ("failed", "h2", "", "")],
        ),
        // Failed at h1, then at h2: the newest is h2, whatever the run hash is now.
        (
            "p.py:moved",
            &[
                ("success", "h0", "/a/0", ""),
                ("failed", "h1", "", ""),
                ("failed", "h2", "", ""),
            ],
        ),
        (
            "p.py:recovered",
            &[
                ("failed", "h1", "", ""),
                ("success", "h1", "/a/1", "{\"y\":\"1\"}"),
            ],
        ),
        // A success without an artifact (a ledger post's) newer than one with.
        (
            "p.py:posted",
            &[
                ("success", "h1", "/a/1", "{}"),
                ("failed", "h2", "", ""),
                ("success", "h3", "", "{\"z\":\"3\"}"),
                ("failed", "h4", "", ""),
            ],
        ),
        // ... and older than one with.
        (
            "p.py:posted_old",
            &[("success", "h1", "", "{}"), ("success", "h2", "/a/2", "")],
        ),
        (
            "p.py:only_posted",
            &[("success", "h1", "", ""), ("failed", "h1", "", "")],
        ),
        // No run hash recorded.
        (
            "p.py:no_hash",
            &[("success", "", "/a/1", ""), ("failed", "", "", "")],
        ),
        (
            "p.py:k[a]",
            &[
                ("failed", "h1", "", ""),
                ("success", "h2", "/k/a", "{}"),
                ("success", "h3", "/k/a3", ""),
            ],
        ),
    ];
    // Interleaved, as runs write them.
    let longest = cases.iter().map(|(_, rows)| rows.len()).max().unwrap();
    for i in 0..longest {
        for (node, rows) in cases {
            if let Some(row) = rows.get(i) {
                insert(&cache, node, *row).await;
            }
        }
    }
    let mut ids: Vec<&str> = cases.iter().map(|(node, _)| *node).collect();
    ids.push("p.py:absent");
    let got = step_histories(&cache, &ids).await;
    assert_eq!(got, every_row(&cache, &ids).await);
    assert_eq!(got.len(), cases.len(), "an id without rows is left out");
    let failing = &got["p.py:failing"];
    assert_eq!(
        (
            failing.latest_status.as_str(),
            failing.latest_run_hash.as_str()
        ),
        ("failed", "h2")
    );
    assert_eq!(failing.last_success.as_ref().unwrap().run_hash, "h1");
    assert_eq!(
        got["p.py:posted"].last_success.as_ref().unwrap().run_hash,
        "h3"
    );
    assert_eq!(
        got["p.py:posted_old"]
            .last_success
            .as_ref()
            .unwrap()
            .run_hash,
        "h2"
    );
    assert!(got["p.py:never"].last_success.is_none());
}

#[tokio::test]
async fn a_long_history_is_not_read() {
    let (_dir, cache) = reader().await;
    const IDS: usize = 40;
    const RUNS: usize = 500;
    // Every id ran `RUNS` times, a failure every seventh run, a success without an
    // artifact every eleventh, newest last: 20k rows.
    cache
        .conn()
        .execute(
            &format!(
                "WITH RECURSIVE r(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM r WHERE i < {}), \
                 k(j) AS (SELECT 0 UNION ALL SELECT j + 1 FROM k WHERE j < {}) \
                 INSERT INTO materializations (node_id, run_hash, status, artifact_path, components) \
                 SELECT 'p.py:n[' || j || ']', 'h' || i, \
                   CASE WHEN i % 7 = 3 THEN 'failed' ELSE 'success' END, \
                   CASE WHEN i % 7 = 3 OR i % 11 = 5 THEN NULL ELSE '/a/' || i END, '{{}}' \
                 FROM r, k ORDER BY i, j",
                RUNS - 1,
                IDS - 1
            ),
            (),
        )
        .await
        .unwrap();
    let names: Vec<String> = (0..IDS).map(|j| format!("p.py:n[{j}]")).collect();
    let ids: Vec<&str> = names.iter().map(String::as_str).collect();
    HISTORY_ROWS.with(|n| n.set(0));
    let got = step_histories(&cache, &ids).await;
    assert_eq!(
        HISTORY_ROWS.with(std::cell::Cell::get),
        IDS,
        "one row per id, not its {RUNS} rows of history"
    );
    assert_eq!(got, every_row(&cache, &ids).await);
    // And SQLite reaches each by seeks: no scan of the table or of a node's rows.
    let list = serde_json::to_string(&ids).unwrap();
    let mut plan = cache
        .conn()
        .query(
            &format!("EXPLAIN QUERY PLAN {}", super::NEWEST_ROWS),
            [list],
        )
        .await
        .unwrap();
    let mut details = Vec::new();
    while let Some(row) = plan.next().await.unwrap() {
        details.push(row.get::<String>(3).unwrap());
    }
    let reads: Vec<&String> = details
        .iter()
        .filter(|d| d.contains("materializations") || d.starts_with("SEARCH"))
        .collect();
    assert!(
        reads.iter().all(|d| d.starts_with("SEARCH")),
        "every read of materializations is a seek: {details:?}"
    );
    assert!(
        details
            .iter()
            .any(|d| d.contains("idx_mat_node_rest (node_id=? AND id>?)")),
        "the success without an artifact is looked for only after the newest with one: {details:?}"
    );
}
