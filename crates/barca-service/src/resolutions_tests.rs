//! `barca history RUN_ID --keys` over records no run writes any more or only rarely writes
//! (#1387): a node recorded by its number of keys, and a key set that is not stored. The
//! rows are written here because no owner writes them on demand.

use crate::resolutions::{Line, visit};

async fn database(statements: &[&str]) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").to_str().unwrap().to_owned();
    barca_db::db::init_db(&path).await.unwrap();
    let (_db, conn) = barca_db::db::open_conn(&path).await.unwrap();
    for (key, hash) in [("a", "h1"), ("b", "h2"), ("gone", "h3")] {
        conn.execute(
            "INSERT INTO materializations (node_id, run_hash, run_id, status, artifact_path) \
             VALUES (?1, ?2, 'first', 'success', ?2 || '.json')",
            [format!("p.py:n[k={key}]"), hash.to_owned()],
        )
        .await
        .unwrap();
    }
    for sql in statements {
        conn.execute(sql, ()).await.unwrap();
    }
    (dir, path)
}

/// A successful run that opened at generation 3 and recorded `body`.
fn run(run_id: &str, body: &str) -> [String; 2] {
    [
        format!("INSERT INTO resolution_sets (digest, body) VALUES ('d-{run_id}', '{body}')"),
        format!(
            "INSERT INTO runs (run_id, command, files, status, resolved_from, resolution_set) \
             VALUES ('{run_id}', 'get', '[]', 'success', 3, 'd-{run_id}')"
        ),
    ]
}

/// The key lines as (key, status, exact), and the node line.
async fn lines(path: &str, run_id: &str) -> (Vec<(String, String, bool)>, serde_json::Value) {
    let mut keys = Vec::new();
    let mut node = serde_json::Value::Null;
    visit(path, run_id, None, |line| match line {
        Line::Key(key) => keys.push((key.partition.unwrap_or_default(), key.status, key.exact)),
        Line::Node(line) => node = serde_json::to_value(line).unwrap(),
        Line::Run(run) => assert!(run.recorded),
    })
    .await
    .unwrap();
    (keys, node)
}

fn key(key: &str, status: &str, exact: bool) -> (String, String, bool) {
    (key.to_owned(), status.to_owned(), exact)
}

/// The second review finding of #1402. A run that recorded only how many keys a node had
/// lists the keys with a result up to the run; when that is another number, a key that had
/// left the node is among them, and every key line of the node says the listing is not
/// exact before the node's line does.
#[tokio::test]
async fn a_counted_node_whose_count_differs_marks_every_key_line() {
    let two = run("two", r#"{"v":1,"nodes":{"p.py:n":{"keys":2}}}"#);
    let three = run("three", r#"{"v":1,"nodes":{"p.py:n":{"keys":3}}}"#);
    let (_dir, path) = database(&[&two[0], &two[1], &three[0], &three[1]]).await;
    let (keys, node) = lines(&path, "two").await;
    assert_eq!(
        keys,
        [
            key("k=a", "cached", false),
            key("k=b", "cached", false),
            key("k=gone", "cached", false)
        ]
    );
    assert_eq!(
        (
            &node["keys"],
            &node["expected"],
            &node["listed"],
            &node["exact"]
        ),
        (
            &serde_json::json!("counted"),
            &serde_json::json!(2),
            &serde_json::json!(3),
            &serde_json::json!(false)
        )
    );
    // The same rows under a count that matches: the keys with a result are the run's.
    let (keys, node) = lines(&path, "three").await;
    assert!(keys.iter().all(|(_, _, exact)| *exact), "{keys:?}");
    assert_eq!(node["exact"], serde_json::json!(true));
}

/// A run that recorded which keys a node had lists exactly those: a key that left the node
/// is not listed, and a key of the node with no result on record is not known. A key set
/// that was never stored reads as a count.
#[tokio::test]
async fn a_recorded_key_set_is_what_is_listed() {
    let named = run(
        "named",
        r#"{"v":1,"nodes":{"p.py:n":{"keys":3,"members":"keys:x"}}}"#,
    );
    let lost = run(
        "lost",
        r#"{"v":1,"nodes":{"p.py:n":{"keys":2,"members":"keys:missing"}}}"#,
    );
    let (_dir, path) = database(&[
        &named[0],
        &named[1],
        &lost[0],
        &lost[1],
        r#"INSERT INTO key_sets (name, body) VALUES ('keys:x', '{"v":1,"keys":["k=a","k=b","k=new"]}')"#,
    ])
    .await;
    let (keys, node) = lines(&path, "named").await;
    assert_eq!(
        keys,
        [
            key("k=a", "cached", true),
            key("k=b", "cached", true),
            key("k=new", "unknown", true)
        ]
    );
    assert_eq!(
        serde_json::json!({
            "node": "p.py:n", "partitioned": true, "keys": "recorded", "expected": 3,
            "listed": 3, "computed": 0, "cached": 2, "skipped": 0, "failed": 0, "unknown": 1,
            "exact": false,
        }),
        node
    );
    let (keys, node) = lines(&path, "lost").await;
    assert_eq!(keys.len(), 3);
    assert!(keys.iter().all(|(_, _, exact)| !*exact));
    assert_eq!(node["keys"], serde_json::json!("counted"));
}
