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

/// Every successful row of the keys of `base` whose artifact is a file of its own on this
/// machine (not a place in a pack, not a store location), in id order. The rows of results
/// already packed are not read: an asset of 100,000 packed keys that comes due for its last
/// thousand costs those thousand.
pub async fn loose_results(conn: &Connection, base: &str) -> Result<Vec<ResultRow>, libsql::Error> {
    let (from, to) = super::materializations::key_range(base);
    let mut rows = conn
        .query(
            "SELECT m.id, m.node_id, m.run_hash, m.artifact_path, \
             COALESCE(m.artifact_format, ''), COALESCE(m.artifact_size_bytes, 0), \
             COALESCE(m.created_at, ''), m.evicted_at IS NOT NULL, m.output_hash, \
             m.id = (SELECT n.id FROM materializations n WHERE n.node_id = m.node_id \
                     AND n.status = 'success' AND n.artifact_path IS NOT NULL \
                     ORDER BY n.id DESC LIMIT 1) \
             FROM materializations m \
             WHERE m.node_id >= ?1 AND m.node_id < ?2 AND m.status = 'success' \
             AND m.artifact_path IS NOT NULL AND m.artifact_path != '' \
             AND m.artifact_path NOT LIKE '%.pack#%' AND m.artifact_path NOT LIKE '%://%' \
             ORDER BY m.id",
            [from, to],
        )
        .await?;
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
    Ok(out)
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
        let rows = loose_results(&conn, "p.py:a").await.unwrap();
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
        let rows = loose_results(&conn, "p.py:a").await.unwrap();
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
