//! Packed local copies of results that are recorded in an artifact store
//! (`docs/engineering/artifact-packs.md`, "With a store").
//!
//! With a store, a result's row records its object in the store, and this machine's copy (its
//! "mirror") is a file at the same relative path under the local artifact directory. `barca gc`
//! packs small mirrors into pack files (`barca_model::packs`) as it packs the results of an
//! environment without a store, but the row cannot say so: it is the store location that the
//! ledger, the backups and every other machine read. So the place of a packed mirror is kept
//! here, by store location:
//!
//! ```text
//! store_path  the location the result's rows record (`materializations.artifact_path`)
//! place       `<asset>/packs/<id>.pack#<offset>+<length><ext>`, relative to the local
//!             artifact directory of the environment
//! sha256      of the bytes there, checked when they were copied into the pack
//! through     the newest row id at `store_path` when they were copied
//! ```
//!
//! `place` is relative so that it can only name a pack of the environment that reads it: a
//! database copied or restored into another project directory on the same machine does not
//! read (or reclaim) the packs of the directory it came from, and a project directory that is
//! moved keeps its packed copies. Every function here takes and returns the place as a path
//! below `root`, the local artifact directory ([`absolute`], [`relative`]).
//!
//! The table describes this machine's disk, like `evicted_at` and `last_read_at`. A row is
//! used only while its pack holds the range and `sha256` is the digest the result is recorded
//! with; anything else (a database restored on another machine, a result computed again with
//! other bytes) reads as "no local copy", and the result is fetched from the store as a file.
//! Evicting the result removes its row here.
//!
//! An additive table of metadata format 1: `init_db` creates it, a database from an earlier
//! release gains it in the additive migration, and one without it (opened read-only, a copy
//! being validated) reads as having no packed mirror.

use libsql::Connection;

pub(crate) const CREATE: &str = "CREATE TABLE IF NOT EXISTS mirror_packs (
    store_path TEXT PRIMARY KEY,
    place TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    through INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID";

/// `place` as it is recorded: relative to `root`. `None` when it is not below `root`.
pub fn relative(root: &str, place: &str) -> Option<String> {
    let rest = place
        .strip_prefix(root.trim_end_matches('/'))?
        .strip_prefix('/')?;
    sound(rest).then(|| rest.to_string())
}

/// The recorded `place` as a path below `root`. `None` for a place that is not a relative
/// path staying below it (an absolute path, a `..`): no entry leads out of the environment.
pub fn absolute(root: &str, place: &str) -> Option<String> {
    sound(place).then(|| format!("{}/{place}", root.trim_end_matches('/')))
}

fn sound(place: &str) -> bool {
    !place.is_empty()
        && !place.starts_with('/')
        && !place.contains('\\')
        && place
            .split('/')
            .all(|part| part != ".." && !part.is_empty())
}

/// Create the table in a database that does not have it (one written by an earlier release
/// and not opened for writing since).
pub async fn ensure(conn: &Connection) -> Result<(), libsql::Error> {
    conn.execute(CREATE, ()).await.map(|_| ())
}

/// One packed mirror.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mirror {
    pub store_path: String,
    pub place: String,
    pub sha256: String,
}

async fn has_table(conn: &Connection) -> bool {
    let Ok(mut rows) = conn
        .query(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'mirror_packs'",
            (),
        )
        .await
    else {
        return false;
    };
    let found = matches!(rows.next().await, Ok(Some(_)));
    while let Ok(Some(_)) = rows.next().await {}
    found
}

/// Every packed mirror, its place below `root`. Empty when the database has no such table.
pub async fn all(conn: &Connection, root: &str) -> Result<Vec<Mirror>, libsql::Error> {
    if !has_table(conn).await {
        return Ok(Vec::new());
    }
    let mut rows = conn
        .query("SELECT store_path, place, sha256 FROM mirror_packs", ())
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        let Some(place) = absolute(root, &row.get::<String>(1)?) else {
            continue;
        };
        out.push(Mirror {
            store_path: row.get(0)?,
            place,
            sha256: row.get(2)?,
        });
    }
    Ok(out)
}

/// The pack files the packed mirrors are in, as paths below `root`. Empty when the database
/// has no such table.
pub async fn packs(conn: &Connection, root: &str) -> Result<Vec<String>, libsql::Error> {
    if !has_table(conn).await {
        return Ok(Vec::new());
    }
    let mut rows = conn
        .query(
            "SELECT DISTINCT substr(place, 1, instr(place, '#') - 1) FROM mirror_packs",
            (),
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        if let Some(pack) = absolute(root, &row.get::<String>(0)?) {
            out.push(pack);
        }
    }
    Ok(out)
}

/// [`packs`] of the database at `db_path`; empty when it is not there or cannot be read.
pub async fn packs_in(db_path: &str, root: &str) -> Vec<String> {
    if !std::path::Path::new(db_path).exists() {
        return Vec::new();
    }
    let _g = super::db_guard().await;
    let Ok((_db, conn)) = super::open_conn(db_path).await else {
        return Vec::new();
    };
    packs(&conn, root).await.unwrap_or_default()
}

/// [`all`] of the database at `db_path`; empty when it is not there or cannot be read.
pub async fn all_in(db_path: &str, root: &str) -> Vec<Mirror> {
    if !std::path::Path::new(db_path).exists() {
        return Vec::new();
    }
    let _g = super::db_guard().await;
    let Ok((_db, conn)) = super::open_conn(db_path).await else {
        return Vec::new();
    };
    all(&conn, root).await.unwrap_or_default()
}

/// The packed mirror of `store_path` a reader may use: one whose result is live, that is, a
/// successful row that is not marked evicted records it with the digest that was packed. A
/// result marked evicted has no local copy as far as readers and `barca gc` are concerned
/// (its range is dead and may be gone at any pass), whatever its pack still holds.
pub async fn get(conn: &Connection, root: &str, store_path: &str) -> Option<Mirror> {
    // No table: the statement does not compile, which is the same answer.
    let mut rows = conn
        .query(
            "SELECT place, sha256 FROM mirror_packs WHERE store_path = ?1 \
             AND EXISTS (SELECT 1 FROM materializations m \
             WHERE m.artifact_path = mirror_packs.store_path AND m.status = 'success' \
             AND m.evicted_at IS NULL AND m.output_hash = mirror_packs.sha256)",
            [store_path],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    Some(Mirror {
        store_path: store_path.to_string(),
        place: absolute(root, &row.get::<String>(0).ok()?)?,
        sha256: row.get(1).ok()?,
    })
}

/// Whether any packed mirror is recorded. False when the database has no such table.
pub async fn any(conn: &Connection) -> bool {
    let Ok(mut rows) = conn.query("SELECT 1 FROM mirror_packs LIMIT 1", ()).await else {
        return false;
    };
    let found = matches!(rows.next().await, Ok(Some(_)));
    while let Ok(Some(_)) = rows.next().await {}
    found
}

/// Call `each(store_path, place, sha256)` for every packed mirror a reader may use ([`get`])
/// whose store location begins with `prefix`, which ends in `/` (the results of one asset): a
/// range of the primary key.
pub async fn each_below(
    conn: &Connection,
    root: &str,
    prefix: &str,
    mut each: impl FnMut(&str, &str, &str),
) -> Result<(), libsql::Error> {
    let Some(stem) = prefix.strip_suffix('/') else {
        return Ok(());
    };
    // `0` is the character after `/`.
    let mut rows = conn
        .query(
            "SELECT store_path, place, sha256 FROM mirror_packs \
             WHERE store_path >= ?1 AND store_path < ?2 \
             AND EXISTS (SELECT 1 FROM materializations m \
             WHERE m.artifact_path = mirror_packs.store_path AND m.status = 'success' \
             AND m.evicted_at IS NULL AND m.output_hash = mirror_packs.sha256)",
            [prefix.to_string(), format!("{stem}0")],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        let (store_path, place, sha256) = (
            row.get_str(0)?.to_string(),
            row.get_str(1)?.to_string(),
            row.get_str(2)?.to_string(),
        );
        if let Some(place) = absolute(root, &place) {
            each(&store_path, &place, &sha256);
        }
    }
    Ok(())
}

/// Record that the mirror of `store_path` is at `place`, holding `sha256`, unless what was
/// copied may no longer be the result: a row was recorded at `store_path` after row id
/// `through` (the result was computed again; its new file is what the store is sent), or its
/// upload is pending (the upload is made from the file); or `place` is not below `root`.
/// Returns whether it was recorded.
pub async fn put(
    conn: &Connection,
    root: &str,
    store_path: &str,
    place: &str,
    sha256: &str,
    through: i64,
) -> Result<bool, libsql::Error> {
    let Some(place) = relative(root, place) else {
        return Ok(false);
    };
    let n = conn
        .execute(
            "INSERT OR REPLACE INTO mirror_packs (store_path, place, sha256, through) \
             SELECT ?1, ?2, ?3, ?4 \
             WHERE NOT EXISTS (SELECT 1 FROM materializations \
                               WHERE artifact_path = ?1 AND id > ?4) \
             AND NOT EXISTS (SELECT 1 FROM pending_uploads WHERE store_path = ?1)",
            libsql::params![store_path, place, sha256, through],
        )
        .await?;
    Ok(n > 0)
}

/// Move the mirror of `store_path` from `from` to `to` (its pack was written again). Compare
/// and set: 0 when it is no longer at `from`.
pub async fn repoint(
    conn: &Connection,
    root: &str,
    store_path: &str,
    from: &str,
    to: &str,
) -> Result<u64, libsql::Error> {
    let (Some(from), Some(to)) = (relative(root, from), relative(root, to)) else {
        return Ok(0);
    };
    conn.execute(
        "UPDATE mirror_packs SET place = ?3 WHERE store_path = ?1 AND place = ?2",
        libsql::params![store_path, from, to],
    )
    .await
}

/// Forget the packed mirrors of `store_paths` (they were evicted). Nothing when there is no
/// table. Returns how many there were.
pub async fn remove(conn: &Connection, store_paths: &[&str]) -> Result<u64, libsql::Error> {
    if store_paths.is_empty() || !has_table(conn).await {
        return Ok(0);
    }
    let mut removed = 0;
    for store_path in store_paths {
        removed += conn
            .execute(
                "DELETE FROM mirror_packs WHERE store_path = ?1",
                [*store_path],
            )
            .await?;
    }
    Ok(removed)
}

/// Forget the packed mirror of `store_path` if it is at `place`.
pub async fn remove_at(
    conn: &Connection,
    root: &str,
    store_path: &str,
    place: &str,
) -> Result<u64, libsql::Error> {
    let Some(place) = relative(root, place) else {
        return Ok(0);
    };
    conn.execute(
        "DELETE FROM mirror_packs WHERE store_path = ?1 AND place = ?2",
        [store_path, place.as_str()],
    )
    .await
}

/// One packed mirror in a pack, with the newest row that reads it.
#[derive(Debug, Clone)]
pub struct RangeMirror {
    pub store_path: String,
    pub place: String,
    pub sha256: String,
    /// The node id of a successful row at `store_path` that is not marked evicted and is
    /// recorded with `sha256`; `None` when there is none (the rows were trimmed, the result was
    /// evicted by an older barca, which does not know this table, or it was recorded again
    /// with other bytes): nothing reads the range, it is dead.
    pub node_id: Option<String>,
    pub run_hash: Option<String>,
}

/// The packed mirrors whose place is a range of the pack recorded as `pack`.
pub async fn of_pack(
    conn: &Connection,
    root: &str,
    pack: &str,
) -> Result<Vec<RangeMirror>, libsql::Error> {
    if !has_table(conn).await {
        return Ok(Vec::new());
    }
    let Some(pack) = relative(root, pack) else {
        return Ok(Vec::new());
    };
    // `$` is the character after `#`. The table has no index on `place`: a pass reads it for
    // the packs it looks at, and it is as long as the packed mirrors of this machine.
    let mut rows = conn
        .query(
            "SELECT p.store_path, p.place, p.sha256, \
             (SELECT m.node_id FROM materializations m WHERE m.artifact_path = p.store_path \
              AND m.status = 'success' AND m.evicted_at IS NULL AND m.output_hash = p.sha256 \
              ORDER BY m.id DESC LIMIT 1), \
             (SELECT m.run_hash FROM materializations m WHERE m.artifact_path = p.store_path \
              AND m.status = 'success' AND m.evicted_at IS NULL AND m.output_hash = p.sha256 \
              ORDER BY m.id DESC LIMIT 1) \
             FROM mirror_packs p WHERE p.place >= ?1 AND p.place < ?2",
            [format!("{pack}#"), format!("{pack}$")],
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        let Some(place) = absolute(root, &row.get::<String>(1)?) else {
            continue;
        };
        out.push(RangeMirror {
            store_path: row.get(0)?,
            place,
            sha256: row.get(2)?,
            node_id: row.get::<String>(3).ok().filter(|n| !n.is_empty()),
            run_hash: row.get::<String>(4).ok().filter(|h| !h.is_empty()),
        });
    }
    Ok(out)
}

/// The SQL range of the store locations below `store_root`: `artifact_path >= <lo> AND
/// artifact_path < <hi>`, as literals.
fn below(store_root: &str) -> String {
    let root = store_root.trim_end_matches('/').replace('\'', "''");
    // `0` is the character after `/`.
    format!("artifact_path >= '{root}/' AND artifact_path < '{root}0'")
}

/// The filter of the rows whose mirror a pack pass may pack, for a scan of `materializations`:
/// successful keyed results below `store_root` in a packable format, at most `max_bytes`, with
/// a digest, not evicted, and recorded after their mirror was last packed (a row recorded at a
/// packed location is the result computed again: its new file is loose). The counterpart of
/// [`super::packs::loose_small_filter`] for an environment with a store.
pub fn loose_small_filter(store_root: &str, max_bytes: u64) -> String {
    format!(
        "status = 'success' AND evicted_at IS NULL AND artifact_path IS NOT NULL \
         AND artifact_format IN ('json', 'pickle') AND artifact_size_bytes <= {max_bytes} \
         AND instr(node_id, '[') > 0 AND output_hash IS NOT NULL AND {} \
         AND NOT EXISTS (SELECT 1 FROM mirror_packs p WHERE p.store_path = artifact_path \
                         AND p.through >= materializations.id)",
        below(store_root)
    )
}

/// One successful row of a partitioned asset recorded in the store, with its packed mirror.
#[derive(Debug, Clone)]
pub struct StoreRow {
    pub row: super::packs::ResultRow,
    /// Where the mirror is packed already, the digest there, and the newest row id at the
    /// location when it was packed.
    pub packed: Option<(String, String, i64)>,
}

/// The join and the conditions of the rows [`store_results`] reads of `materializations m`.
fn store_rows(store_root: &str, unpacked_only: bool) -> (&'static str, String) {
    let only = if unpacked_only {
        "AND (p.store_path IS NULL OR m.id > p.through)"
    } else {
        ""
    };
    (
        "LEFT JOIN mirror_packs p ON p.store_path = m.artifact_path",
        format!(
            "m.status = 'success' AND m.{} {only} \
             AND NOT EXISTS (SELECT 1 FROM pending_uploads u \
                             WHERE u.store_path = m.artifact_path)",
            below(store_root).replace(" AND artifact_path", " AND m.artifact_path")
        ),
    )
}

/// The next page of the keys of `base` with a row [`store_results`] reads, after the node id
/// `after` ([`super::packs::Page`]).
pub async fn store_page(
    conn: &Connection,
    base: &str,
    store_root: &str,
    unpacked_only: bool,
    after: Option<&str>,
    limit: usize,
) -> Result<super::packs::Page, libsql::Error> {
    let (join, filter) = store_rows(store_root, unpacked_only);
    super::packs::page(conn, join, &filter, base, after, limit).await
}

/// Every successful row of the keys of `base` recorded below `store_root` whose upload is not
/// pending, in id order. With `unpacked_only`, not the rows whose mirror was packed since they
/// were recorded: an asset of 100,000 packed keys that comes due for its last thousand costs
/// those thousand. With `page`, the rows at the locations of that page alone, less the
/// locations an earlier page held.
pub async fn store_results(
    conn: &Connection,
    root: &str,
    base: &str,
    store_root: &str,
    unpacked_only: bool,
    page: Option<&super::packs::Page>,
) -> Result<Vec<StoreRow>, libsql::Error> {
    let (from, to) = super::materializations::key_range(base);
    let (join, filter) = store_rows(store_root, unpacked_only);
    let sql = format!(
        "SELECT m.id, m.node_id, m.run_hash, m.artifact_path, \
         COALESCE(m.artifact_format, ''), COALESCE(m.artifact_size_bytes, 0), \
         COALESCE(m.created_at, ''), m.evicted_at IS NOT NULL, m.output_hash, \
         m.id = (SELECT n.id FROM materializations n WHERE n.node_id = m.node_id \
                 AND n.status = 'success' AND n.artifact_path IS NOT NULL \
                 ORDER BY n.id DESC LIMIT 1), \
         p.place, p.sha256, p.through \
         FROM materializations m {join} \
         WHERE m.node_id >= ?1 AND m.node_id < ?2 AND {filter} {} \
         ORDER BY m.id",
        if page.is_some() {
            super::packs::AT_PAGE
        } else {
            ""
        }
    );
    let mut rows = match page {
        Some(page) => conn.query(&sql, [from, to, page.paths_json()]).await?,
        None => conn.query(&sql, [from, to]).await?,
    };
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        let place = row.get::<String>(10).ok().and_then(|p| absolute(root, &p));
        let sha256 = row.get::<String>(11).ok();
        out.push(StoreRow {
            row: super::packs::ResultRow {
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
            },
            packed: place
                .zip(sha256)
                .map(|(place, sha256)| (place, sha256, row.get::<i64>(12).unwrap_or(0))),
        });
    }
    Ok(match page {
        Some(page) => super::packs::unread(page, out, |row| &row.row),
        None => out,
    })
}

/// The base node ids of the rows after `through` that [`loose_small_filter`] selects, one per
/// row, and the highest row id there is.
pub async fn loose_small_since(
    conn: &Connection,
    through: i64,
    store_root: &str,
    max_bytes: u64,
) -> Result<(i64, Vec<String>), libsql::Error> {
    super::packs::small_since(conn, through, &loose_small_filter(store_root, max_bytes)).await
}

/// Remove the packed mirrors no result reads any more: no successful row that is not marked
/// evicted is recorded at their store location with their digest; and those whose place is
/// not a path below the artifact directory ([`absolute`]). Returns how many.
pub async fn prune(conn: &Connection) -> Result<u64, libsql::Error> {
    if !has_table(conn).await {
        return Ok(0);
    }
    conn.execute(
        "DELETE FROM mirror_packs WHERE NOT EXISTS (SELECT 1 FROM materializations m \
         WHERE m.artifact_path = mirror_packs.store_path AND m.status = 'success' \
         AND m.evicted_at IS NULL AND m.output_hash = mirror_packs.sha256) \
         OR place LIKE '/%' OR place LIKE '%..%' OR place LIKE '%//%'",
        (),
    )
    .await
}

/// Forget every packed mirror in the pack `pack` (the file is not there). Returns how many.
pub async fn remove_of_pack(
    conn: &Connection,
    root: &str,
    pack: &str,
) -> Result<u64, libsql::Error> {
    if !has_table(conn).await {
        return Ok(0);
    }
    let Some(pack) = relative(root, pack) else {
        return Ok(0);
    };
    conn.execute(
        "DELETE FROM mirror_packs WHERE place >= ?1 AND place < ?2",
        [format!("{pack}#"), format!("{pack}$")],
    )
    .await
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
        for (node, hash, artifact, format, digest) in [
            ("p.py:a[k=1]", "h1", "s3://b/r/a/h1/h1.json", "json", "d1"),
            ("p.py:a[k=2]", "h2", "s3://b/r/a/h2/h2.pkl", "pickle", "d2"),
            // Another store root, a file of this machine, an unkeyed result.
            ("p.py:a[k=3]", "h3", "s3://b/r2/a/h3/h3.json", "json", "d3"),
            ("p.py:a[k=4]", "h4", "art/a/h4/h4.json", "json", "d4"),
            ("p.py:a", "h5", "s3://b/r/a/h5/h5.json", "json", "d5"),
        ] {
            conn.execute(
                "INSERT INTO materializations (node_id, run_hash, artifact_path, \
                 artifact_format, artifact_size_bytes, status, output_hash) \
                 VALUES (?1, ?2, ?3, ?4, 20, 'success', ?5)",
                (node, hash, artifact, format, digest),
            )
            .await
            .unwrap();
        }
        (dir, path)
    }

    #[tokio::test]
    async fn a_mirror_is_recorded_unless_the_result_moved_on_or_is_not_uploaded() {
        let (_dir, path) = seeded().await;
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        let k1 = "s3://b/r/a/h1/h1.json";
        let k2 = "s3://b/r/a/h2/h2.pkl";
        assert!(
            put(&conn, "/l", k1, "/l/a/packs/1.pack#13+20.json", "d1", 1)
                .await
                .unwrap()
        );
        assert_eq!(
            get(&conn, "/l", k1).await.unwrap().place,
            "/l/a/packs/1.pack#13+20.json"
        );
        // A row recorded at the location after the one that was read: not recorded.
        assert!(
            !put(&conn, "/l", k2, "/l/a/packs/1.pack#99+20.pkl", "d2", 1)
                .await
                .unwrap()
        );
        // Its upload is pending: not recorded.
        conn.execute(
            "INSERT INTO pending_uploads (store_path, node_id, local_path) VALUES (?1, 'n', 'f')",
            [k2],
        )
        .await
        .unwrap();
        assert!(
            !put(&conn, "/l", k2, "/l/a/packs/1.pack#99+20.pkl", "d2", 9)
                .await
                .unwrap()
        );
        assert_eq!(get(&conn, "/l", k2).await, None);

        // Compare and set on the place.
        assert_eq!(
            repoint(&conn, "/l", k1, "/l/other#1+2.json", "/l/x")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            repoint(
                &conn,
                "/l",
                k1,
                "/l/a/packs/1.pack#13+20.json",
                "/l/a/packs/2.pack#13+20.json"
            )
            .await
            .unwrap(),
            1
        );
        let of = of_pack(&conn, "/l", "/l/a/packs/2.pack").await.unwrap();
        assert_eq!(of.len(), 1);
        assert_eq!(of[0].node_id.as_deref(), Some("p.py:a[k=1]"));
        assert!(
            of_pack(&conn, "/l", "/l/a/packs/1.pack")
                .await
                .unwrap()
                .is_empty()
        );

        // Evicted: the range is dead, and a prune forgets it.
        db::materializations::mark_evicted(&conn, k1).await.unwrap();
        assert_eq!(
            of_pack(&conn, "/l", "/l/a/packs/2.pack").await.unwrap()[0].node_id,
            None
        );
        assert_eq!(prune(&conn).await.unwrap(), 1);
        assert!(all(&conn, "/l").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_rows_a_pass_reads_are_the_keys_below_the_store_root() {
        let (_dir, path) = seeded().await;
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        let nodes = |rows: &[StoreRow]| -> Vec<String> {
            rows.iter().map(|r| r.row.node_id.clone()).collect()
        };
        let rows = store_results(&conn, "/l", "p.py:a", "s3://b/r", false, None)
            .await
            .unwrap();
        assert_eq!(nodes(&rows), ["p.py:a[k=1]", "p.py:a[k=2]"]);
        // A trailing slash on the root, and a root with a quote in it, are the same question.
        let rows = store_results(&conn, "/l", "p.py:a", "s3://b/r/", false, None)
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(
            store_results(&conn, "/l", "p.py:a", "s3://b/r'x", false, None)
                .await
                .unwrap()
                .is_empty()
        );

        put(
            &conn,
            "/l",
            "s3://b/r/a/h1/h1.json",
            "/l/a/packs/1.pack#13+20.json",
            "d1",
            9,
        )
        .await
        .unwrap();
        let rows = store_results(&conn, "/l", "p.py:a", "s3://b/r", true, None)
            .await
            .unwrap();
        assert_eq!(nodes(&rows), ["p.py:a[k=2]"]);
        let rows = store_results(&conn, "/l", "p.py:a", "s3://b/r", false, None)
            .await
            .unwrap();
        assert_eq!(
            rows[0].packed,
            Some((
                "/l/a/packs/1.pack#13+20.json".to_string(),
                "d1".to_string(),
                9
            ))
        );
        let (latest, bases) = loose_small_since(&conn, 0, "s3://b/r", 1024).await.unwrap();
        assert_eq!((latest, bases), (5, vec!["p.py:a".to_string()]));
        // The key computed again at the same location: a row after the one it was packed at.
        conn.execute(
            "INSERT INTO materializations (id, node_id, run_hash, artifact_path, \
             artifact_format, artifact_size_bytes, status, output_hash) \
             VALUES (20, 'p.py:a[k=1]', 'h1', 's3://b/r/a/h1/h1.json', 'json', 20, 'success', 'd1')",
            (),
        )
        .await
        .unwrap();
        let rows = store_results(&conn, "/l", "p.py:a", "s3://b/r", true, None)
            .await
            .unwrap();
        assert_eq!(nodes(&rows), ["p.py:a[k=2]", "p.py:a[k=1]"]);
        let (_, bases) = loose_small_since(&conn, 5, "s3://b/r", 1024).await.unwrap();
        assert_eq!(bases, ["p.py:a"]);
    }

    #[tokio::test]
    async fn a_place_is_recorded_below_the_artifact_directory_and_read_below_the_readers() {
        let (_dir, path) = seeded().await;
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        let k1 = "s3://b/r/a/h1/h1.json";
        assert!(
            put(&conn, "/l/", k1, "/l/a/packs/1.pack#13+20.json", "d1", 9)
                .await
                .unwrap()
        );
        // The same database under another project directory names that directory's pack.
        assert_eq!(
            get(&conn, "/other", k1).await.unwrap().place,
            "/other/a/packs/1.pack#13+20.json"
        );
        assert_eq!(
            of_pack(&conn, "/other", "/other/a/packs/1.pack")
                .await
                .unwrap()
                .len(),
            1
        );
        // A place outside the directory is not recorded.
        let k2 = "s3://b/r/a/h2/h2.pkl";
        assert!(
            !put(&conn, "/l", k2, "/elsewhere/1.pack#1+2.pkl", "d2", 9)
                .await
                .unwrap()
        );
        assert!(
            !put(&conn, "/l", k2, "/l/../x/1.pack#1+2.pkl", "d2", 9)
                .await
                .unwrap()
        );
        // One written as an absolute path or leading out is never read, and a prune drops it.
        for bad in ["/l/a/packs/1.pack#13+20.pkl", "../a/1.pack#13+20.pkl"] {
            conn.execute(
                "INSERT OR REPLACE INTO mirror_packs (store_path, place, sha256, through) \
                 VALUES (?1, ?2, 'd2', 9)",
                [k2, bad],
            )
            .await
            .unwrap();
            assert_eq!(get(&conn, "/l", k2).await, None);
            assert_eq!(all(&conn, "/l").await.unwrap().len(), 1);
            assert_eq!(prune(&conn).await.unwrap(), 1);
        }
        assert!(any(&conn).await);
        assert_eq!(packs(&conn, "/x").await.unwrap(), ["/x/a/packs/1.pack"]);
        let mut seen = Vec::new();
        each_below(&conn, "/x", "s3://b/r/a/", |at, place, sha| {
            seen.push((at.to_string(), place.to_string(), sha.to_string()));
        })
        .await
        .unwrap();
        assert_eq!(
            seen,
            [(
                k1.to_string(),
                "/x/a/packs/1.pack#13+20.json".to_string(),
                "d1".to_string()
            )]
        );
        seen.clear();
        each_below(&conn, "/x", "s3://b/r/other/", |at, _, _| {
            seen.push((at.into(), String::new(), String::new()))
        })
        .await
        .unwrap();
        assert!(seen.is_empty());
        // Marked evicted: no reader uses the entry, though it is still recorded.
        db::materializations::mark_evicted(&conn, k1).await.unwrap();
        assert_eq!(get(&conn, "/l", k1).await, None);
        let mut live = 0;
        each_below(&conn, "/l", "s3://b/r/a/", |_, _, _| live += 1)
            .await
            .unwrap();
        assert_eq!(live, 0);
        assert_eq!(all(&conn, "/l").await.unwrap().len(), 1);
        assert_eq!(
            remove_of_pack(&conn, "/l", "/l/a/packs/2.pack")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            remove_of_pack(&conn, "/l", "/l/a/packs/1.pack")
                .await
                .unwrap(),
            1
        );
        assert!(all(&conn, "/l").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_database_without_the_table_has_no_packed_mirror() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").to_str().unwrap().to_string();
        db::init_db(&path).await.unwrap();
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        conn.execute("DROP TABLE mirror_packs", ()).await.unwrap();
        assert!(!any(&conn).await);
        assert!(all(&conn, "/l").await.unwrap().is_empty());
        assert_eq!(get(&conn, "/l", "s3://b/x.json").await, None);
        assert_eq!(remove(&conn, &["s3://b/x.json"]).await.unwrap(), 0);
        ensure(&conn).await.unwrap();
        assert_eq!(remove(&conn, &["s3://b/x.json"]).await.unwrap(), 0);
        assert_eq!(prune(&conn).await.unwrap(), 0);
        assert!(of_pack(&conn, "/l", "/l/1.pack").await.unwrap().is_empty());
    }
}
