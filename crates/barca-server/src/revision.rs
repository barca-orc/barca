//! Revisions of a served graph, independent of the cache keys of individual steps.
use barca_service::dag::Dag;
use serde_json::{Value, json};
use std::path::Path;

/// Save a stable source set under the same graph load lock as the DAG.
/// Inspectors can recover an existing number but never allocate one.
pub(crate) fn snapshot(db: &str, dag: &Dag, writable: bool) -> std::io::Result<Value> {
    let mut files = std::collections::BTreeMap::new();
    for file in &dag.files_read {
        if !matches!(
            file.extension().and_then(|e| e.to_str()),
            Some("py" | "sql")
        ) {
            continue;
        }
        match std::fs::read_to_string(file) {
            Ok(body) => {
                files.insert(file, body);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
    }
    // The loader observed these files before this second read. Never pair
    // the old DAG with the source of a concurrent edit.
    if dag.files_read.iter().any(|path| {
        barca_service::file_state::FileState::of(path).as_ref() != dag.files_seen.get(path)
    }) {
        return Ok(Value::Null);
    }
    let graph_digest = dag.ledger_digest();
    let digest = barca_service::hash::sha256_hex(&serde_json::to_vec(&(&graph_digest, &files))?);
    let dir = Path::new(db).with_added_extension("graphs");
    if !writable {
        let saved = std::fs::read(dir.join("current.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok());
        let number = saved
            .filter(|v| v["digest"] == digest)
            .and_then(|v| v["number"].as_u64());
        return Ok(json!({"number":number,"digest":digest,"graph_digest":graph_digest}));
    }
    std::fs::create_dir_all(&dir)?;
    let lock = std::fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("lock"))?;
    lock.lock()?;
    let current = dir.join("current.json");
    let mut number = 1u64;
    match std::fs::read(&current) {
        Ok(bytes) => {
            let last: Value = serde_json::from_slice(&bytes)?;
            let n = last["number"]
                .as_u64()
                .ok_or_else(|| std::io::Error::other("invalid graph revision"))?;
            if last["digest"] == digest {
                return Ok(last);
            }
            number = n
                .checked_add(1)
                .ok_or_else(|| std::io::Error::other("graph revision overflow"))?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e),
    }
    let receipt = json!({"number":number,"digest":digest,"graph_digest":graph_digest});
    let path = dir.join(format!("{number}.json"));
    let mut temp = tempfile::NamedTempFile::new_in(&dir)?;
    serde_json::to_writer(
        &mut temp,
        &json!({"revision":receipt,"files":files,"graph":dag.to_parts()}),
    )?;
    temp.as_file().sync_all()?;
    if let Err(e) = temp.persist_noclobber(&path) {
        if e.error.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(e.error);
        }
        let saved: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        if saved["revision"] != receipt {
            return Err(std::io::Error::other("conflicting graph revision"));
        }
    }
    let mut temp = tempfile::NamedTempFile::new_in(&dir)?;
    serde_json::to_writer(&mut temp, &receipt)?;
    temp.as_file().sync_all()?;
    temp.persist(current)?;
    Ok(receipt)
}
