//! Replacement of generation-scoped freshness evidence, separate from history recording.
//! The caller retains its CacheReader guards through preparation and this transaction.
//!
//! A proof is kept per node, at the generation (highest `materializations.id`) it was
//! published at. It stays usable while no row written after that generation belongs to the
//! node or to anything upstream of it ([`touched`]); a row elsewhere in the metadata, another
//! run's included, leaves it alone (#951).
use super::{Proof, db_error, generation};
use barca_db::db;
use barca_model::BarcaError;
use std::collections::HashMap;

/// The planned nodes and every node upstream of them, in topological order, each with the
/// nodes it reads directly (inputs, collected partitions, sensors, `partitions_from`
/// sources: every edge of the graph). A proof of a node depends on rows of exactly these.
pub(super) type Cone = Vec<(String, Vec<String>)>;

/// The highest id of a row written after `after`, by logical node (a partition key's row
/// counts for its node), leaving out the rows of `except_run`. Ids are not dense (the metadata
/// trim deletes rows): only the rows present are read, and the trim never deletes a node's
/// latest success, so a deleted row after `after` always leaves a later row of its node.
pub(super) async fn rows_since(
    conn: &libsql::Connection,
    after: i64,
    except_run: Option<&str>,
) -> Result<HashMap<String, i64>, BarcaError> {
    // A node id never has a `[` (`StepId::parse`): what follows the first is the key.
    let base = "CASE WHEN instr(node_id, '[') > 0 THEN substr(node_id, 1, instr(node_id, '[') - 1) ELSE node_id END";
    let mut rows = match except_run {
        Some(run) => conn.query(
            &format!("SELECT {base}, MAX(id) FROM materializations NOT INDEXED WHERE id > ?1 AND (run_id IS NULL OR run_id != ?2) GROUP BY 1"),
            (after, run.to_owned()),
        ).await,
        None => conn.query(
            &format!("SELECT {base}, MAX(id) FROM materializations NOT INDEXED WHERE id > ?1 GROUP BY 1"),
            [after],
        ).await,
    }
    .map_err(db_error)?;
    let mut last = HashMap::new();
    while let Some(row) = rows.next().await.map_err(db_error)? {
        last.insert(
            row.get::<String>(0).map_err(db_error)?,
            row.get::<i64>(1).map_err(db_error)?,
        );
    }
    Ok(last)
}

/// For each node of `cone` whose node or upstream has a row in `rows` (from [`rows_since`]),
/// the highest such row id. A node missing from the result was not touched.
pub(super) fn touched(cone: &Cone, rows: &HashMap<String, i64>) -> HashMap<String, i64> {
    let mut reach: HashMap<String, i64> = HashMap::new();
    if rows.is_empty() {
        return reach;
    }
    for (id, upstream) in cone {
        let last = upstream
            .iter()
            .filter_map(|up| reach.get(up))
            .chain(rows.get(id))
            .max()
            .copied();
        if let Some(last) = last {
            reach.insert(id.clone(), last);
        }
    }
    reach
}

/// Publish the evidence of the nodes no other run touched since this run opened at
/// `validated_through`. The write reservation covers validation and replacement together;
/// another process cannot insert materializations between checking for interference and
/// committing the proofs. A node with another run's row in its cone keeps whatever proof is on
/// record (another run's may be valid), except one older than that row, which can never be used
/// again and is deleted. Returns whether every proof and discard was applied.
/// This does not order cache-only observations: they still need explicit revision ownership.
pub(super) async fn publish_proofs(
    conn: &libsql::Connection,
    key: &str,
    validated_through: i64,
    run_id: &str,
    cone: &Cone,
    proofs: &HashMap<String, Proof>,
    discarded: &[String],
) -> Result<bool, BarcaError> {
    db::with_tx(conn, "BEGIN IMMEDIATE", "freshness proofs", async {
        let generation = self::generation(conn).await?;
        let foreign = touched(
            cone,
            &rows_since(conn, validated_through, Some(run_id)).await?,
        );
        db::freshness_proofs::delete_other_keys(conn, &format!("{key}:"), generation)
            .await
            .map_err(db_error)?;
        let mut complete = true;
        let mut stale = db::freshness_proofs::DeleteOlderProof::prepare(conn)
            .await
            .map_err(db_error)?;
        // Cache-only reversion can keep the same metadata generation. Explicitly
        // remove discarded proofs so an oversized selection cannot revive one.
        let mut remove = db::freshness_proofs::DeleteProof::prepare(conn)
            .await
            .map_err(db_error)?;
        for id in discarded {
            if let Some(last) = foreign.get(id) {
                complete = false;
                stale
                    .run(format!("{key}:{id}"), *last)
                    .await
                    .map_err(db_error)?;
                continue;
            }
            remove.run(format!("{key}:{id}")).await.map_err(db_error)?;
        }
        let mut insert = db::freshness_proofs::ReplaceProof::prepare(conn)
            .await
            .map_err(db_error)?;
        for (id, proof) in proofs {
            if let Some(last) = foreign.get(id) {
                complete = false;
                stale
                    .run(format!("{key}:{id}"), *last)
                    .await
                    .map_err(db_error)?;
                continue;
            }
            let snapshot =
                serde_json::to_string(proof).map_err(|e| BarcaError::Other(e.to_string()))?;
            insert
                .run(format!("{key}:{id}"), generation, snapshot)
                .await
                .map_err(db_error)?;
        }
        Ok(complete)
    })
    .await
}

#[cfg(test)]
mod publication_tests {
    use super::*;

    async fn database() -> (tempfile::TempDir, db::DbHandle, libsql::Connection) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("proofs.db").to_str().unwrap().to_owned();
        db::init_db(&path).await.unwrap();
        let (database, conn) = db::open_conn(&path).await.unwrap();
        (dir, database, conn)
    }

    async fn materialize_node(conn: &libsql::Connection, node: &str, run: &str) {
        conn.execute(
            "INSERT INTO materializations (node_id, run_hash, run_id) VALUES (?1, 'h', ?2)",
            [node, run],
        )
        .await
        .unwrap();
    }

    async fn materialize(conn: &libsql::Connection, run: &str) {
        materialize_node(conn, "p.py:a", run).await;
    }

    /// `p.py:a` feeds `p.py:b`; `p.py:c` is unconnected to either.
    fn cone() -> Cone {
        vec![
            ("p.py:a".to_owned(), vec![]),
            ("p.py:b".to_owned(), vec!["p.py:a".to_owned()]),
            ("p.py:c".to_owned(), vec![]),
        ]
    }

    fn proofs() -> HashMap<String, Proof> {
        HashMap::from([("p.py:a".to_owned(), Proof::default())])
    }

    fn proofs_of(ids: &[&str]) -> HashMap<String, Proof> {
        ids.iter()
            .map(|id| ((*id).to_owned(), Proof::default()))
            .collect()
    }

    async fn count(conn: &libsql::Connection) -> i64 {
        conn.query("SELECT count(*) FROM freshness_proofs", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap()
    }

    /// The proofs on record: (node, generation), sorted.
    async fn recorded(conn: &libsql::Connection) -> Vec<(String, i64)> {
        let mut rows = conn
            .query(
                "SELECT substr(id, length('scope:') + 1), generation FROM freshness_proofs ORDER BY id",
                (),
            )
            .await
            .unwrap();
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            out.push((row.get(0).unwrap(), row.get(1).unwrap()));
        }
        out
    }

    /// Another run that materialized `a` after this run prepared may also have published its
    /// own proof of `a`, which is valid: this run's publication neither replaces nor deletes it.
    #[tokio::test]
    async fn a_materialization_after_preparation_rejects_the_proof_without_deleting_prior_evidence()
    {
        let (_dir, _db, conn) = database().await;
        let generation = generation(&conn).await.unwrap();
        // A separate connection commits after this run prepared its proof, then publishes.
        let other_db = libsql::Builder::new_local(_dir.path().join("proofs.db"))
            .build()
            .await
            .unwrap();
        let other = other_db.connect().unwrap();
        materialize(&other, "other").await;
        let theirs = super::generation(&other).await.unwrap();
        assert!(
            publish_proofs(&other, "scope", theirs, "other", &cone(), &proofs(), &[])
                .await
                .unwrap()
        );
        assert!(
            !publish_proofs(&conn, "scope", generation, "mine", &cone(), &proofs(), &[])
                .await
                .unwrap()
        );
        assert!(
            !publish_proofs(
                &conn,
                "scope",
                generation,
                "mine",
                &cone(),
                &HashMap::new(),
                &["p.py:a".to_owned()]
            )
            .await
            .unwrap()
        );
        assert_eq!(recorded(&conn).await, [("p.py:a".to_owned(), theirs)]);
    }

    /// A proof published before another run's row in its cone can never be used again; the
    /// publication that finds the row deletes it instead of leaving it to be read and rejected
    /// by every later run.
    #[tokio::test]
    async fn a_proof_older_than_another_runs_row_in_its_cone_is_deleted() {
        let (_dir, _db, conn) = database().await;
        let first = generation(&conn).await.unwrap();
        assert!(
            publish_proofs(
                &conn,
                "scope",
                first,
                "mine",
                &cone(),
                &proofs_of(&["p.py:a", "p.py:b", "p.py:c"]),
                &[]
            )
            .await
            .unwrap()
        );
        let opened = generation(&conn).await.unwrap();
        materialize(&conn, "other").await;
        assert!(
            !publish_proofs(
                &conn,
                "scope",
                opened,
                "mine",
                &cone(),
                &proofs_of(&["p.py:a", "p.py:b", "p.py:c"]),
                &[]
            )
            .await
            .unwrap()
        );
        let now = generation(&conn).await.unwrap();
        assert_eq!(recorded(&conn).await, [("p.py:c".to_owned(), now)]);
    }

    #[tokio::test]
    async fn foreign_work_is_rejected_even_if_it_precedes_the_generation_read() {
        let (_dir, _db, conn) = database().await;
        let validated = generation(&conn).await.unwrap();
        materialize(&conn, "other").await;
        assert!(
            !publish_proofs(&conn, "scope", validated, "mine", &cone(), &proofs(), &[])
                .await
                .unwrap()
        );
        assert_eq!(count(&conn).await, 0);
    }

    #[tokio::test]
    async fn own_progress_and_cache_only_discard_publish_at_the_same_generation() {
        let (_dir, _db, conn) = database().await;
        let validated = generation(&conn).await.unwrap();
        materialize(&conn, "mine").await;
        let prepared = generation(&conn).await.unwrap();
        assert!(
            publish_proofs(&conn, "scope", validated, "mine", &cone(), &proofs(), &[])
                .await
                .unwrap()
        );
        assert_eq!(count(&conn).await, 1);
        assert!(
            publish_proofs(
                &conn,
                "scope",
                prepared,
                "mine",
                &cone(),
                &HashMap::new(),
                &["p.py:a".to_owned()]
            )
            .await
            .unwrap()
        );
        assert_eq!(count(&conn).await, 0);
    }

    #[tokio::test]
    async fn a_failed_replacement_rolls_back_proof_deletions() {
        let (_dir, _db, conn) = database().await;
        let prepared = generation(&conn).await.unwrap();
        assert!(
            publish_proofs(&conn, "scope", prepared, "mine", &cone(), &proofs(), &[])
                .await
                .unwrap()
        );
        conn.execute("CREATE TRIGGER reject_proof BEFORE INSERT ON freshness_proofs BEGIN SELECT RAISE(ABORT, 'injected proof failure'); END", ()).await.unwrap();
        assert!(
            publish_proofs(
                &conn,
                "scope",
                prepared,
                "mine",
                &cone(),
                &proofs(),
                &["p.py:a".to_owned()]
            )
            .await
            .is_err()
        );
        assert_eq!(count(&conn).await, 1);
    }

    /// Another run's row for a node outside a proof's cone (`c`) leaves the proofs of `a` and
    /// `b` publishable: they are written at the current generation, `c`'s is withheld (#951).
    #[tokio::test]
    async fn another_runs_unrelated_row_withholds_only_its_own_nodes_proof() {
        let (_dir, _db, conn) = database().await;
        let opened = generation(&conn).await.unwrap();
        materialize_node(&conn, "p.py:a", "mine").await;
        materialize_node(&conn, "p.py:c", "other").await;
        materialize_node(&conn, "p.py:b", "mine").await;
        let now = generation(&conn).await.unwrap();
        assert!(
            !publish_proofs(
                &conn,
                "scope",
                opened,
                "mine",
                &cone(),
                &proofs_of(&["p.py:a", "p.py:b", "p.py:c"]),
                &[]
            )
            .await
            .unwrap()
        );
        assert_eq!(
            recorded(&conn).await,
            [("p.py:a".to_owned(), now), ("p.py:b".to_owned(), now)]
        );
    }

    /// A row upstream (`a`) withholds everything below it; a row downstream (`b`) withholds
    /// only `b`: nothing about `a`'s result depends on what reads it.
    #[tokio::test]
    async fn an_upstream_row_withholds_its_readers_and_a_downstream_row_only_itself() {
        let (_dir, _db, conn) = database().await;
        let opened = generation(&conn).await.unwrap();
        materialize_node(&conn, "p.py:a", "other").await;
        assert!(
            !publish_proofs(
                &conn,
                "scope",
                opened,
                "mine",
                &cone(),
                &proofs_of(&["p.py:a", "p.py:b"]),
                &[]
            )
            .await
            .unwrap()
        );
        assert_eq!(count(&conn).await, 0);

        let (_dir, _db, conn) = database().await;
        let opened = generation(&conn).await.unwrap();
        materialize_node(&conn, "p.py:b", "other").await;
        let now = generation(&conn).await.unwrap();
        assert!(
            !publish_proofs(
                &conn,
                "scope",
                opened,
                "mine",
                &cone(),
                &proofs_of(&["p.py:a", "p.py:b"]),
                &[]
            )
            .await
            .unwrap()
        );
        assert_eq!(recorded(&conn).await, [("p.py:a".to_owned(), now)]);
    }

    /// One partition key's row is a row of its node; rows without a run (a server ledger's,
    /// an older release's) are another run's.
    #[tokio::test]
    async fn a_partition_keys_row_and_a_row_without_a_run_count_for_the_node() {
        let (_dir, _db, conn) = database().await;
        let opened = generation(&conn).await.unwrap();
        materialize_node(&conn, "p.py:a[day=2024-01-01]", "other").await;
        conn.execute(
            "INSERT INTO materializations (node_id, run_hash) VALUES ('p.py:c', 'h')",
            (),
        )
        .await
        .unwrap();
        assert!(
            !publish_proofs(
                &conn,
                "scope",
                opened,
                "mine",
                &cone(),
                &proofs_of(&["p.py:a", "p.py:b", "p.py:c"]),
                &[]
            )
            .await
            .unwrap()
        );
        assert_eq!(count(&conn).await, 0);
    }

    /// Ids are not dense: the trim deletes rows. What is read is the rows present after a
    /// generation, not a count of ids.
    #[tokio::test]
    async fn rows_since_reads_the_rows_present_across_deleted_ids() {
        let (_dir, _db, conn) = database().await;
        for node in ["p.py:a", "p.py:a[k=1]", "p.py:c", "p.py:b", "p.py:c"] {
            materialize_node(&conn, node, "other").await;
        }
        conn.execute("DELETE FROM materializations WHERE id IN (2, 3)", ())
            .await
            .unwrap();
        let since = rows_since(&conn, 1, None).await.unwrap();
        assert_eq!(
            since,
            HashMap::from([("p.py:b".to_owned(), 4), ("p.py:c".to_owned(), 5)])
        );
        let since = rows_since(&conn, 0, Some("other")).await.unwrap();
        assert!(since.is_empty());
        // A later id than any deleted one is still a later id (AUTOINCREMENT never reuses).
        conn.execute("DELETE FROM materializations WHERE id = 5", ())
            .await
            .unwrap();
        materialize_node(&conn, "p.py:a", "other").await;
        assert_eq!(
            rows_since(&conn, 4, None).await.unwrap(),
            HashMap::from([("p.py:a".to_owned(), 6)])
        );
    }

    #[test]
    fn touched_carries_the_latest_row_down_every_edge_and_never_up() {
        let cone: Cone = vec![
            ("s".to_owned(), vec![]),
            ("a".to_owned(), vec![]),
            ("b".to_owned(), vec!["a".to_owned(), "s".to_owned()]),
            ("c".to_owned(), vec!["b".to_owned()]),
            ("d".to_owned(), vec![]),
        ];
        let rows = HashMap::from([("s".to_owned(), 7), ("b".to_owned(), 9)]);
        assert_eq!(
            touched(&cone, &rows),
            HashMap::from([
                ("s".to_owned(), 7),
                ("b".to_owned(), 9),
                ("c".to_owned(), 9),
            ])
        );
        let rows = HashMap::from([("a".to_owned(), 3), ("gone.py:x".to_owned(), 4)]);
        assert_eq!(
            touched(&cone, &rows),
            HashMap::from([
                ("a".to_owned(), 3),
                ("b".to_owned(), 3),
                ("c".to_owned(), 3),
            ])
        );
    }
}
