use super::*;
use crate::incremental::tests::{dag_of, incremental_for, phase_of, reached};
use barca_decide::evidence::Proof;
use barca_model::resolutions::Keys;
use barca_model::source_observation::Source;
use sha2::{Digest, Sha256};
use std::sync::Arc;

fn selected(text: &str) -> Hit {
    Hit::Selected(text.to_owned())
}

/// What a cache hit records, by where the newest result of its step is.
#[test]
fn a_hit_records_nothing_only_when_it_is_the_newest_result_at_the_run_s_generation() {
    // The newest result when the run opened, at the run's hash: the rule, nothing recorded.
    assert_eq!(hit("h", Some((7, "h")), 7), Hit::Newest);
    assert_eq!(hit("h", Some((3, "h")), 7), Hit::Newest);
    // A return to earlier code: the newest is at another run hash.
    assert_eq!(hit("h", Some((7, "other")), 7), selected("h"));
    // No result the lookup sees (none this machine may read): named by its run hash, and a
    // reader that finds none says it does not know.
    assert_eq!(hit("h", None, 7), selected("h"));
    // Another run wrote the result while this one ran: named by its row, because "the
    // newest at this run hash" is another row after a refresh.
    assert_eq!(hit("h", Some((8, "h")), 7), selected("h@8"));
    // The newest was written while this one ran, at another run hash: which row at the
    // run's hash is the newest has to be asked.
    assert_eq!(hit("h", Some((8, "other")), 7), Hit::Ask);
}

async fn database(rows: &[(&str, &str)]) -> (tempfile::TempDir, CacheReader) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").to_str().unwrap().to_owned();
    barca_db::db::init_db(&path).await.unwrap();
    {
        let (_db, conn) = barca_db::db::open_conn(&path).await.unwrap();
        for (node, hash) in rows {
            conn.execute(
                "INSERT INTO materializations (node_id, run_hash, run_id, status, \
                 artifact_path, artifact_format, artifact_size_bytes) \
                 VALUES (?1, ?2, 'r', 'success', ?2 || '.json', 'json', 1)",
                [*node, *hash],
            )
            .await
            .unwrap();
        }
    }
    let cache = CacheReader::open(&path).await.unwrap();
    (dir, cache)
}

/// The lookup behind the record, against rows: one query for the window, and one more only
/// for the steps another run wrote beside this one at another run hash.
#[tokio::test]
async fn the_exceptions_are_the_hits_that_were_not_the_newest_result_when_the_run_opened() {
    let (_dir, cache) = database(&[
        ("p.py:n[k=newest]", "h1"),  // row 1
        ("p.py:n[k=older]", "h2"),   // row 2
        ("p.py:n[k=older]", "new"),  // row 3
        ("p.py:n[k=beside]", "old"), // row 4: the run opened here
        ("p.py:n[k=beside]", "h4"),  // row 5, written beside the run
        ("p.py:n[k=twice]", "h5"),   // row 6, beside the run
        ("p.py:n[k=twice]", "new"),  // row 7, beside the run, after it
        ("p.py:n[k=back]", "h6"),    // row 8... below
    ])
    .await;
    // `back`: at the run's hash before it opened, and at another one beside it.
    cache
        .conn()
        .execute(
            "UPDATE materializations SET id = 0 WHERE node_id = 'p.py:n[k=back]'",
            (),
        )
        .await
        .unwrap();
    cache
        .conn()
        .execute(
            "INSERT INTO materializations (node_id, run_hash, run_id, status, artifact_path, \
             artifact_format, artifact_size_bytes) \
             VALUES ('p.py:n[k=back]', 'new', 'r', 'success', 'x.json', 'json', 1)",
            (),
        )
        .await
        .unwrap();
    let hashes: HashMap<String, String> = [
        ("newest", "h1"),
        ("older", "h2"),
        ("beside", "h4"),
        ("twice", "h5"),
        ("back", "h6"),
        ("none", "h7"),
    ]
    .into_iter()
    .map(|(key, hash)| (format!("p.py:n[k={key}]"), hash.to_owned()))
    .collect();
    let mut decided: Vec<&String> = hashes.keys().collect();
    decided.sort();
    let (selected, older) = exceptions(&cache, &decided, &hashes, 4).await.unwrap();
    let selected: HashMap<&str, &str> = selected
        .iter()
        .map(|(id, text)| (key_of("p.py:n", id), text.as_str()))
        .collect();
    assert_eq!(
        selected,
        HashMap::from([
            ("k=older", "h2"),
            ("k=beside", "h4@5"),
            ("k=twice", "h5@6"),
            ("k=back", "h6"),
            ("k=none", "h7"),
        ])
    );
    // What the proofs' publication asks of the same steps: is the newest result at another
    // run hash.
    let mut older: Vec<&str> = older.iter().map(|id| key_of("p.py:n", id)).collect();
    older.sort_unstable();
    assert_eq!(older, ["k=back", "k=older", "k=twice"]);
}

/// A run without proofs records the steps it decided: the keys of a partitioned node,
/// sorted, and an unpartitioned node by itself.
#[test]
fn a_run_without_proofs_lists_the_keys_it_decided() {
    let hashes: HashMap<String, String> = ["p.py:n[k=b]", "p.py:n[k=a]", "p.py:up"]
        .into_iter()
        .map(|id| (id.to_owned(), "h".to_owned()))
        .collect();
    let mut set = Set::new();
    listed(&mut set, &hashes);
    assert_eq!(
        set.encode().1,
        r#"{"v":1,"nodes":{"p.py:n":{"listed":["k=a","k=b"]},"p.py:up":{}}}"#
    );
}

const PIPELINE: &str = r#"
from barca import asset, partitions, partitions_from

@asset()
def source():
    return ["x", "y"]

@asset(partitions={"k": partitions(["b", "a", 3])})
def declared(k):
    return k

@asset(partitions={"k": partitions_from(source)})
def derived(k):
    return k

@asset(partitions={"k": partitions(["a", "b"]), "j": partitions(["x", "y"])})
def grid(k, j):
    return k
"#;

/// The keys as the one run that stores them reads them.
fn keys_of(from: &KeysFrom<'_>) -> Vec<String> {
    Keys::new(from.keys().unwrap()).keys
}

/// Which keys a node had, named without reading or copying them: the declared keys, the
/// source's membership, or the keys the run decided when it decided them all.
#[test]
fn a_node_s_key_set_is_named_from_what_the_run_already_holds() {
    let dag = dag_of(PIPELINE);
    let mut incremental = incremental_for(&phase_of(&dag));
    let hashes: HashMap<String, String> = [
        "p.py:grid[j=x,k=a]",
        "p.py:grid[j=x,k=b]",
        "p.py:grid[j=y,k=a]",
        "p.py:grid[j=y,k=b]",
        "p.py:derived[k=x]",
    ]
    .into_iter()
    .map(|id| (id.to_owned(), "h".to_owned()))
    .collect();
    let mut decided = None;

    // Declared keys: the name is theirs, in the order declared; an integer is its text.
    let (name, from) = members(
        &dag,
        &incremental,
        "p.py:declared",
        3,
        &mut decided,
        &hashes,
    )
    .expect("declared keys");
    assert_eq!(name, keys_name(["k", "b", "a", "3"]));
    assert!(matches!(from, KeysFrom::Declared(..)));
    assert_eq!(keys_of(&from), ["k=3", "k=a", "k=b"]);
    // A count that is not the number declared: the run does not say which keys.
    assert!(
        members(
            &dag,
            &incremental,
            "p.py:declared",
            2,
            &mut decided,
            &hashes
        )
        .is_none()
    );
    assert!(decided.is_some_and(|by_base| !by_base.contains_key("p.py:declared")));
    let mut decided = None;

    // More than one dimension: the keys the run decided, when it decided every one.
    let (name, from) =
        members(&dag, &incremental, "p.py:grid", 4, &mut decided, &hashes).expect("decided keys");
    assert_eq!(
        name,
        keys_name(["", "j=x,k=a", "j=x,k=b", "j=y,k=a", "j=y,k=b"])
    );
    assert_eq!(keys_of(&from).len(), 4);
    assert!(members(&dag, &incremental, "p.py:grid", 5, &mut decided, &hashes).is_none());

    // A partition source: its membership hash is the name, and nothing is read for it.
    let file = tempfile::NamedTempFile::new().unwrap();
    let text = r#"["x", "y"]"#;
    std::fs::write(file.path(), text).unwrap();
    let source = Source::read(
        file.path().to_str().unwrap(),
        &barca_model::hash::hex(&Sha256::digest(text.as_bytes())),
    )
    .unwrap();
    let membership = source.membership_hash.clone();
    reached(
        &mut incremental,
        "p.py:source",
        Proof {
            count: 1,
            source: Some(Arc::new(source)),
            ..Default::default()
        },
    );
    reached(
        &mut incremental,
        "p.py:derived",
        Proof {
            count: 2,
            ..Default::default()
        },
    );
    let (name, from) =
        members(&dag, &incremental, "p.py:derived", 2, &mut decided, &hashes).expect("source keys");
    assert_eq!(name, format!("source:{membership}:k"));
    assert_eq!(keys_of(&from), ["k=x", "k=y"]);
    // The file is read only to store the keys: a name does not need it.
    drop(file);
    assert!(members(&dag, &incremental, "p.py:derived", 2, &mut decided, &hashes).is_some());
    // The source counted another number of keys than the node had: not named by it, and
    // the run decided one key of two.
    assert!(members(&dag, &incremental, "p.py:derived", 3, &mut decided, &hashes).is_none());
}
