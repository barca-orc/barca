//! The rows of packed results (`barca_model::packs`): what `barca gc`'s pack pass reads, and
//! the one write that moves a result's row from its file to a range of a pack. The pass itself
//! (what to pack, when, and the files) is `barca_store::gc::packs`.
//!
//! A packed result is recorded in `artifact_path` like any other, as
//! `<pack>#<offset>+<length><ext>`, so there is no column for it and no migration: every query
//! that addresses a result by its path (eviction marks, `last_read_at`) addresses a range the
//! same way.

use libsql::Connection;

/// One successful row of a partitioned asset that names an artifact.
#[derive(Debug, Clone)]
pub struct ResultRow {
    pub id: i64,
    /// With its partition key.
    pub node_id: String,
    pub run_hash: Option<String>,
    pub path: String,
    pub format: String,
    pub size_bytes: u64,
    /// UTC, `YYYY-MM-DD HH:MM:SS`.
    pub created_at: String,
    pub evicted: bool,
    /// SHA-256 of the artifact's bytes, when the worker recorded it.
    pub output_hash: Option<String>,
    /// The newest successful row of its key that names an artifact.
    pub current: bool,
}

/// The rows a pass reads of `materializations m`: successful, with an artifact that is a file
/// of its own on this machine (not a place in a pack, not a store location).
const LOOSE: &str = "m.status = 'success' AND m.artifact_path IS NOT NULL \
     AND m.artifact_path != '' AND m.artifact_path NOT LIKE '%.pack#%' \
     AND m.artifact_path NOT LIKE '%://%'";

/// Some keys of an asset, in node id order, and the artifact paths their rows name: what a
/// pass reads of an asset at a time ([`loose_page`]). A pass that read every row of an asset
/// to pack what its few seconds allow held 200,000 rows after every command (#655).
#[derive(Debug, Clone)]
pub struct Page {
    /// The paths, as a JSON array.
    paths: String,
    /// The node id the page starts after.
    after: Option<String>,
    /// The last node id of the page, to start the next one after. `None` once no key is left.
    pub next: Option<String>,
}

impl Page {
    /// The paths, as the JSON array the queries take.
    pub(crate) fn paths_json(&self) -> String {
        self.paths.clone()
    }

    /// Whether `node_id` is in a page before this one.
    fn before(&self, node_id: &str) -> bool {
        self.after.as_deref().is_some_and(|after| node_id <= after)
    }
}

/// The next page of the keys of `base` with a row `filter` selects (conditions on
/// `materializations m`, which `join` extends), after the node id `after`: about `limit` rows,
/// and every row of each key it holds.
pub(crate) async fn page(
    conn: &Connection,
    join: &str,
    filter: &str,
    base: &str,
    after: Option<&str>,
    limit: usize,
) -> Result<Page, libsql::Error> {
    let (from, to) = super::materializations::key_range(base);
    let read = async |lower: &str, low: &str, upper: &str, high: &str, limit: i64| {
        let mut rows = conn
            .query(
                &format!(
                    "SELECT m.node_id, m.artifact_path FROM materializations m {join} \
                     WHERE m.node_id {lower} ?1 AND m.node_id {upper} ?2 AND {filter} \
                     ORDER BY m.node_id, m.id DESC LIMIT ?3"
                ),
                libsql::params![low, high, limit],
            )
            .await?;
        let mut out: Vec<(String, String)> = Vec::new();
        while let Some(row) = rows.next().await? {
            out.push((row.get(0)?, row.get(1)?));
        }
        Ok::<_, libsql::Error>(out)
    };
    let limit = limit.max(1);
    let mut rows = match after {
        Some(after) => read(">", after, "<", &to, limit as i64).await?,
        None => read(">=", &from, "<", &to, limit as i64).await?,
    };
    let mut next = None;
    if rows.len() == limit {
        // The last key may have rows past the limit: it goes to the next page, whole. A key
        // that fills a page by itself is read whole here.
        let last = rows[rows.len() - 1].0.clone();
        if rows[0].0 == last {
            rows = read(">=", &last, "<=", &last, i64::MAX).await?;
        } else {
            rows.retain(|(node, _)| *node != last);
        }
        next = rows.last().map(|(node, _)| node.clone());
    }
    let mut paths: Vec<&str> = rows.iter().map(|(_, path)| path.as_str()).collect();
    paths.sort_unstable();
    paths.dedup();
    Ok(Page {
        paths: serde_json::to_string(&paths).unwrap_or_else(|_| "[]".to_string()),
        after: after.map(str::to_string),
        next,
    })
}

/// The condition that keeps the rows at the paths of a page, whose JSON is parameter `?3`.
pub(crate) const AT_PAGE: &str = "AND m.artifact_path IN (SELECT value FROM json_each(?3))";

/// Drop the rows at a path that a row of a page before `page` names too: the path was read
/// with that page, with every row that names it.
pub(crate) fn unread<T>(page: &Page, rows: Vec<T>, of: impl Fn(&T) -> &ResultRow) -> Vec<T> {
    if page.after.is_none() {
        return rows;
    }
    let read: std::collections::HashSet<String> = rows
        .iter()
        .map(&of)
        .filter(|row| page.before(&row.node_id))
        .map(|row| row.path.clone())
        .collect();
    if read.is_empty() {
        return rows;
    }
    rows.into_iter()
        .filter(|row| !read.contains(&of(row).path))
        .collect()
}

/// The next page of the keys of `base` with a loose result ([`loose_results`]), after the node
/// id `after`.
pub async fn loose_page(
    conn: &Connection,
    base: &str,
    after: Option<&str>,
    limit: usize,
) -> Result<Page, libsql::Error> {
    page(conn, "", LOOSE, base, after, limit).await
}

/// Every successful row of the keys of `base` whose artifact is a file of its own on this
/// machine (not a place in a pack, not a store location), in id order. The rows of results
/// already packed are not read: an asset of 100,000 packed keys that comes due for its last
/// thousand costs those thousand. With `page`, the rows at the paths of that page alone, less
/// the paths an earlier page held: each path is read once, with every row that names it.
pub async fn loose_results(
    conn: &Connection,
    base: &str,
    page: Option<&Page>,
) -> Result<Vec<ResultRow>, libsql::Error> {
    let (from, to) = super::materializations::key_range(base);
    let sql = format!(
        "SELECT m.id, m.node_id, m.run_hash, m.artifact_path, \
         COALESCE(m.artifact_format, ''), COALESCE(m.artifact_size_bytes, 0), \
         COALESCE(m.created_at, ''), m.evicted_at IS NOT NULL, m.output_hash, \
         m.id = (SELECT n.id FROM materializations n WHERE n.node_id = m.node_id \
                 AND n.status = 'success' AND n.artifact_path IS NOT NULL \
                 ORDER BY n.id DESC LIMIT 1) \
         FROM materializations m \
         WHERE m.node_id >= ?1 AND m.node_id < ?2 AND {LOOSE} {} \
         ORDER BY m.id",
        if page.is_some() { AT_PAGE } else { "" }
    );
    let mut rows = match page {
        Some(page) => conn.query(&sql, [from, to, page.paths_json()]).await?,
        None => conn.query(&sql, [from, to]).await?,
    };
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(ResultRow {
            id: row.get(0)?,
            node_id: row.get(1)?,
            run_hash: row.get::<String>(2).ok().filter(|h| !h.is_empty()),
            path: row.get(3)?,
            format: row.get(4)?,
            size_bytes: row.get::<i64>(5)?.max(0) as u64,
            created_at: row.get(6)?,
            evicted: row.get::<i64>(7)? != 0,
            output_hash: row.get::<String>(8).ok().filter(|h| !h.is_empty()),
            current: row.get::<i64>(9).unwrap_or(0) != 0,
        });
    }
    Ok(match page {
        Some(page) => unread(page, out, |row| row),
        None => out,
    })
}

/// How many rows of the keys of `base` after the node id `after` the `filter` of a scan of
/// `materializations` selects ([`loose_small_filter`]): what a pass that stopped at `after`
/// left.
pub async fn count_after(
    conn: &Connection,
    base: &str,
    after: &str,
    filter: &str,
) -> Result<u64, libsql::Error> {
    let (_, to) = super::materializations::key_range(base);
    let mut rows = conn
        .query(
            &format!(
                "SELECT COUNT(*) FROM materializations \
                 WHERE node_id > ?1 AND node_id < ?2 AND ({filter})"
            ),
            [after.to_string(), to],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.get::<i64>(0)?.max(0) as u64,
        None => 0,
    })
}

/// Point every row recorded at `from`, up to the row id `through`, to `to`; returns how many
/// rows that was. Compare and set: a row recorded somewhere else since it was read (computed
/// again, repointed by another pass) is not touched, and 0 says so. A row recorded at `from`
/// after `through` was read keeps its path: what it names was written after the bytes at `to`
/// were copied.
pub async fn repoint(
    conn: &Connection,
    from: &str,
    to: &str,
    through: i64,
) -> Result<u64, libsql::Error> {
    conn.execute(
        "UPDATE materializations SET artifact_path = ?2 WHERE artifact_path = ?1 AND id <= ?3",
        libsql::params![from, to, through],
    )
    .await
}

/// One row that names a range of a pack.
#[derive(Debug, Clone)]
pub struct RangeRow {
    pub path: String,
    pub node_id: String,
    pub run_hash: Option<String>,
    /// A successful row that is not marked evicted: its result is read from the pack.
    pub live: bool,
}

/// Every row that names a range of the pack recorded as `pack` (its path as the rows spell
/// it), read through the index on `artifact_path`.
pub async fn rows_of_pack(conn: &Connection, pack: &str) -> Result<Vec<RangeRow>, libsql::Error> {
    // `$` is the character after `#`: the ranges of one pack are one run of the index.
    let mut rows = conn
        .query(
            "SELECT artifact_path, run_hash, status = 'success' AND evicted_at IS NULL, node_id \
             FROM materializations WHERE artifact_path >= ?1 AND artifact_path < ?2",
            [format!("{pack}#"), format!("{pack}$")],
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(RangeRow {
            path: row.get(0)?,
            node_id: row.get(3)?,
            run_hash: row.get::<String>(1).ok().filter(|h| !h.is_empty()),
            live: row.get::<i64>(2)? != 0,
        });
    }
    Ok(out)
}

/// The filter of the rows a pack pass may pack, for a scan of `materializations`: successful
/// keyed results in a packable format, at most `max_bytes`, not evicted and not packed yet.
pub fn loose_small_filter(max_bytes: u64) -> String {
    format!(
        "status = 'success' AND evicted_at IS NULL AND artifact_path IS NOT NULL \
         AND artifact_format IN ('json', 'pickle') AND artifact_size_bytes <= {max_bytes} \
         AND instr(node_id, '[') > 0 AND instr(artifact_path, '.pack#') = 0 \
         AND instr(artifact_path, '://') = 0"
    )
}

/// The base node ids of the rows after `through` that [`loose_small_filter`] selects, one per
/// row, and the highest row id there is (`through` itself when there is none after it).
pub async fn loose_small_since(
    conn: &Connection,
    through: i64,
    max_bytes: u64,
) -> Result<(i64, Vec<String>), libsql::Error> {
    small_since(conn, through, &loose_small_filter(max_bytes)).await
}

/// The base node ids of the rows after `through` that `filter` selects, one per row, and the
/// highest row id there is (`through` itself when there is none after it).
pub(crate) async fn small_since(
    conn: &Connection,
    through: i64,
    filter: &str,
) -> Result<(i64, Vec<String>), libsql::Error> {
    let mut rows = conn
        .query(
            "SELECT COALESCE((SELECT id FROM materializations ORDER BY id DESC LIMIT 1), 0)",
            (),
        )
        .await?;
    let latest = match rows.next().await? {
        Some(row) => row.get::<i64>(0)?,
        None => 0,
    };
    drop(rows);
    if latest <= through {
        return Ok((latest.max(0), Vec::new()));
    }
    let mut rows = conn
        .query(
            &format!(
                "SELECT node_id FROM materializations WHERE id > ?1 AND id <= ?2 AND ({filter})"
            ),
            [through, latest],
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        let node_id: String = row.get(0)?;
        out.push(node_id.split('[').next().unwrap_or(&node_id).to_string());
    }
    Ok((latest, out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;

    async fn seeded() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").to_str().unwrap().to_string();
        db::init_db(&path).await.unwrap();
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        for (node, hash, artifact, format, size, status) in [
            (
                "p.py:a[k=1]",
                "h1",
                "art/a/h1/h1.json",
                "json",
                20,
                "success",
            ),
            (
                "p.py:a[k=2]",
                "h2",
                "art/a/h2/h2.pkl",
                "pickle",
                30,
                "success",
            ),
            (
                "p.py:a[k=3]",
                "h3",
                "art/a/h3/h3.json",
                "json",
                999_999,
                "success",
            ),
            (
                "p.py:a[k=4]",
                "h4",
                "art/a/h4/h4.parquet",
                "parquet",
                20,
                "success",
            ),
            (
                "p.py:a[k=5]",
                "h5",
                "art/a/packs/1.pack#13+2.json",
                "json",
                2,
                "success",
            ),
            (
                "p.py:a[k=6]",
                "h6",
                "s3://b/a/h6/h6.json",
                "json",
                2,
                "success",
            ),
            (
                "p.py:ab[k=1]",
                "h7",
                "art/ab/h7/h7.json",
                "json",
                20,
                "success",
            ),
            ("p.py:a", "h8", "art/a/h8/h8.json", "json", 20, "success"),
        ] {
            conn.execute(
                "INSERT INTO materializations (node_id, run_hash, artifact_path, \
                 artifact_format, artifact_size_bytes, status) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                (node, hash, artifact, format, size, status),
            )
            .await
            .unwrap();
        }
        (dir, path)
    }

    #[tokio::test]
    async fn the_loose_rows_of_an_asset_are_its_keys_files_only() {
        let (_dir, path) = seeded().await;
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        // Not the packed key (k=5), not the one in a store (k=6), not `p.py:ab` or `p.py:a`.
        let rows = loose_results(&conn, "p.py:a", None).await.unwrap();
        let nodes: Vec<&str> = rows.iter().map(|r| r.node_id.as_str()).collect();
        assert_eq!(
            nodes,
            ["p.py:a[k=1]", "p.py:a[k=2]", "p.py:a[k=3]", "p.py:a[k=4]"]
        );
        assert!(rows.iter().all(|r| r.current && !r.evicted));
        assert_eq!(rows[0].run_hash.as_deref(), Some("h1"));
        assert_eq!(
            (rows[1].format.as_str(), rows[1].size_bytes),
            ("pickle", 30)
        );
        // A newer result of a key, loose or packed, makes the older one superseded.
        for (node, artifact) in [
            ("p.py:a[k=1]", "art/a/h9/h9.json"),
            ("p.py:a[k=2]", "art/a/packs/1.pack#20+2.pkl"),
        ] {
            conn.execute(
                "INSERT INTO materializations (node_id, run_hash, artifact_path, status) \
                 VALUES (?1, 'h9', ?2, 'success')",
                (node, artifact),
            )
            .await
            .unwrap();
        }
        let rows = loose_results(&conn, "p.py:a", None).await.unwrap();
        let current: Vec<(&str, bool)> =
            rows.iter().map(|r| (r.path.as_str(), r.current)).collect();
        assert_eq!(
            current,
            [
                ("art/a/h1/h1.json", false),
                ("art/a/h2/h2.pkl", false),
                ("art/a/h3/h3.json", true),
                ("art/a/h4/h4.parquet", true),
                ("art/a/h9/h9.json", true),
            ]
        );
    }

    #[tokio::test]
    async fn only_small_loose_local_keyed_json_and_pickle_results_are_counted() {
        let (_dir, path) = seeded().await;
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        let (latest, bases) = loose_small_since(&conn, 0, 16 * 1024).await.unwrap();
        assert_eq!(latest, 8);
        assert_eq!(bases, ["p.py:a", "p.py:a", "p.py:ab"]);
        // Only the rows after `through`.
        let (latest, bases) = loose_small_since(&conn, 2, 16 * 1024).await.unwrap();
        assert_eq!((latest, bases), (8, vec!["p.py:ab".to_string()]));
        assert_eq!(
            loose_small_since(&conn, 8, 16 * 1024)
                .await
                .unwrap()
                .1
                .len(),
            0
        );
    }

    /// Every loose row of `base`, read `limit` rows of its keys at a time.
    async fn paged(conn: &Connection, base: &str, limit: usize) -> (Vec<ResultRow>, usize) {
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        let mut pages = 0;
        loop {
            let page = loose_page(conn, base, after.as_deref(), limit)
                .await
                .unwrap();
            out.extend(loose_results(conn, base, Some(&page)).await.unwrap());
            pages += 1;
            match page.next {
                Some(next) => after = Some(next),
                None => return (out, pages),
            }
        }
    }

    #[tokio::test]
    async fn the_pages_of_an_asset_hold_each_loose_row_once() {
        let (_dir, path) = seeded().await;
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        // A key with three rows (more than a page of two), and a path two keys name.
        for (node, hash, artifact) in [
            ("p.py:a[k=2]", "h10", "art/a/h1/h10.json"),
            ("p.py:a[k=2]", "h11", "art/a/h1/h11.json"),
            ("p.py:a[k=4]", "h1", "art/a/h1/h1.json"),
        ] {
            conn.execute(
                "INSERT INTO materializations (node_id, run_hash, artifact_path, \
                 artifact_format, artifact_size_bytes, status) \
                 VALUES (?1, ?2, ?3, 'json', 20, 'success')",
                (node, hash, artifact),
            )
            .await
            .unwrap();
        }
        let view = |rows: &[ResultRow]| -> Vec<(i64, String, bool)> {
            let mut view: Vec<_> = rows
                .iter()
                .map(|r| (r.id, r.path.clone(), r.current))
                .collect();
            view.sort();
            view
        };
        let whole = loose_results(&conn, "p.py:a", None).await.unwrap();
        assert_eq!(whole.len(), 7);
        for limit in [1, 2, 3, 5, 100] {
            let (rows, pages) = paged(&conn, "p.py:a", limit).await;
            assert_eq!(view(&rows), view(&whole), "{limit} rows a page");
            assert_eq!(pages == 1, limit == 100, "{limit} rows a page");
        }
        // The path two keys name comes with the first of them, with both rows.
        let first = loose_page(&conn, "p.py:a", None, 2).await.unwrap();
        assert_eq!(first.next.as_deref(), Some("p.py:a[k=1]"));
        let rows = loose_results(&conn, "p.py:a", Some(&first)).await.unwrap();
        let nodes: Vec<&str> = rows.iter().map(|r| r.node_id.as_str()).collect();
        assert_eq!(nodes, ["p.py:a[k=1]", "p.py:a[k=4]"]);
        // A key that fills a page by itself is read whole.
        let second = loose_page(&conn, "p.py:a", first.next.as_deref(), 2)
            .await
            .unwrap();
        assert_eq!(second.next.as_deref(), Some("p.py:a[k=2]"));
        let rows = loose_results(&conn, "p.py:a", Some(&second)).await.unwrap();
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|r| r.node_id == "p.py:a[k=2]"));
    }

    #[tokio::test]
    async fn the_rows_after_a_key_are_counted_without_being_read() {
        let (_dir, path) = seeded().await;
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        let filter = loose_small_filter(16 * 1024);
        let count = async |after: &str| count_after(&conn, "p.py:a", after, &filter).await.unwrap();
        // k=1 and k=2 are small loose results; k=3 is large, k=4 parquet, k=5 packed, k=6 in a
        // store. `p.py:ab` is another asset.
        assert_eq!(count("p.py:a[").await, 2);
        assert_eq!(count("p.py:a[k=1]").await, 1);
        assert_eq!(count("p.py:a[k=2]").await, 0);
    }

    #[tokio::test]
    async fn a_repoint_moves_every_row_at_the_path_and_only_those() {
        let (_dir, path) = seeded().await;
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        conn.execute(
            "INSERT INTO materializations (node_id, run_hash, artifact_path, status) \
             VALUES ('p.py:a[k=1]', 'h1', 'art/a/h1/h1.json', 'success')",
            (),
        )
        .await
        .unwrap();
        let to = "art/a/packs/2.pack#13+20.json";
        assert_eq!(repoint(&conn, "art/a/h1/h1.json", to, 0).await.unwrap(), 0);
        assert_eq!(
            repoint(&conn, "art/a/h1/h1.json", to, i64::MAX)
                .await
                .unwrap(),
            2
        );
        // Again: nothing is recorded there any more.
        assert_eq!(
            repoint(&conn, "art/a/h1/h1.json", to, i64::MAX)
                .await
                .unwrap(),
            0
        );
        let rows = rows_of_pack(&conn, "art/a/packs/2.pack").await.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.path == to && r.live));
        // Another pack's ranges, and a pack whose name starts the same, are not this pack's.
        conn.execute(
            "INSERT INTO materializations (node_id, run_hash, artifact_path, status) \
             VALUES ('p.py:a[k=9]', 'h9', 'art/a/packs/2.pack2#1+2.json', 'success')",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            rows_of_pack(&conn, "art/a/packs/2.pack")
                .await
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            rows_of_pack(&conn, "art/a/packs/1.pack")
                .await
                .unwrap()
                .len(),
            1
        );
        conn.execute(
            "UPDATE materializations SET evicted_at = datetime('now') WHERE artifact_path = ?1",
            [to],
        )
        .await
        .unwrap();
        let rows = rows_of_pack(&conn, "art/a/packs/2.pack").await.unwrap();
        assert!(rows.iter().all(|r| !r.live));
    }
}
