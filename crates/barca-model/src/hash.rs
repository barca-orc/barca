//! Hashing — content-addressed identity for nodes and materializations.
//!
//! Hash protocol:
//! - definition_hash: identity of the code (what determines the result: the function from `def`
//!   on, the decorator parts that count, the dependency cone; see `barca_python::definition`)
//! - run_hash: identity of a specific execution (definition + inputs + partition)

use sha2::{Digest, Sha256};
use std::path::Path;

/// Protocol version — bump when hash computation changes.
pub(crate) const PROTOCOL_VERSION: &str = "1.0.0";

/// `bytes` as lowercase hex, two digits per byte: how every digest barca stores, compares or
/// names a file after is written. One function for all of them, because sha2's output type
/// stopped formatting itself with `{:x}` in 0.11; `tests::digests_are_the_published_sha256`
/// pins what it must keep producing.
pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[usize::from(byte >> 4)] as char);
        out.push(DIGITS[usize::from(byte & 0x0f)] as char);
    }
    out
}

/// Compute the definition hash for a node.
///
/// Inputs:
/// - the node's definition text (`barca_service::definition::node_definition`): the decorator parts
///   that count, in canonical form, then the function from `def` on
/// - the dependency cone hash (helpers, constants)
/// - the node kind, as JSON
/// - protocol version
///
/// [`PROTOCOL_VERSION`] was not bumped when 0.19 changed the first input (#283): how the
/// inputs are combined is the same, and the run hash, which also carries the version, did not
/// change at all.
pub fn definition_hash(function_source: &str, cone_source: &str, metadata_json: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"definition:");
    hasher.update(PROTOCOL_VERSION.as_bytes());
    hasher.update(b"\n");
    hasher.update(function_source.as_bytes());
    hasher.update(b"\n");
    hasher.update(cone_source.as_bytes());
    hasher.update(b"\n");
    hasher.update(metadata_json.as_bytes());
    hex(&hasher.finalize())
}

/// Compute the run hash for a materialization.
///
/// Inputs:
/// - definition_hash of this node
/// - partition key (if any)
/// - upstream materialization IDs (sorted for determinism)
/// - ad-hoc params (if any)
/// - declared env values (if any; see [`crate::envdeps::hash_input`])
///
/// `None` sections contribute nothing, so a node without params or declared env hashes exactly
/// as it did before those sections existed.
pub fn run_hash(
    definition_hash: &str,
    partition_key: Option<&str>,
    upstream_ids: &[&str],
    params: Option<&str>,
    env: Option<&str>,
) -> String {
    let mut sorted = upstream_ids.to_vec();
    sorted.sort();
    run_hash_sorted(
        definition_hash,
        partition_key,
        sorted.into_iter().map(Ok::<_, std::convert::Infallible>),
        params,
        env,
    )
    .unwrap()
}

/// The same protocol as [`run_hash`], consuming tokens already in sorted order. Errors
/// stop hashing; callers must preserve duplicate tokens and merge all input streams.
pub fn run_hash_sorted<E>(
    definition_hash: &str,
    partition_key: Option<&str>,
    upstream_ids: impl IntoIterator<Item = Result<impl AsRef<str>, E>>,
    params: Option<&str>,
    env: Option<&str>,
) -> Result<String, E> {
    let mut hasher = Sha256::new();
    hasher.update(b"run:");
    hasher.update(PROTOCOL_VERSION.as_bytes());
    hasher.update(b"\n");
    hasher.update(definition_hash.as_bytes());
    hasher.update(b"\n");

    if let Some(pk) = partition_key {
        hasher.update(b"partition:");
        hasher.update(pk.as_bytes());
        hasher.update(b"\n");
    }

    for id in upstream_ids {
        let id = id?;
        hasher.update(b"upstream:");
        hasher.update(id.as_ref().as_bytes());
        hasher.update(b"\n");
    }

    if let Some(p) = params {
        hasher.update(b"params:");
        hasher.update(p.as_bytes());
        hasher.update(b"\n");
    }

    if let Some(e) = env {
        hasher.update(b"env:");
        hasher.update(e.as_bytes());
        hasher.update(b"\n");
    }

    Ok(hex(&hasher.finalize()))
}

/// A short digest of `bytes` (the first 16 hex digits of its SHA-256): what a materialization
/// records per component of its run hash, to say later which one changed (#558). Never part of
/// a cache key.
pub fn short_digest(bytes: &[u8]) -> String {
    let mut hex = hex(&Sha256::digest(bytes));
    hex.truncate(16);
    hex
}

/// The SHA-256 of `bytes` as lowercase hex (a deployed file's digest in `GET /project`, and
/// what the CLI compares its copy against).
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

/// The SHA-256 of the file at `path`, as lowercase hex.
pub fn file_sha256(path: &Path) -> std::io::Result<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 16];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex(&hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sorted_run_hash_stops_on_an_input_read_error() {
        let tokens = [Ok("a"), Err("scratch unavailable"), Ok("b")];
        assert_eq!(
            run_hash_sorted("definition", Some("k=a"), tokens, None, None),
            Err("scratch unavailable")
        );
    }

    #[test]
    fn hex_is_two_lowercase_digits_per_byte() {
        assert_eq!(hex(&[]), "");
        assert_eq!(hex(&[0x00, 0x0f, 0xa0, 0xff, 0x09]), "000fa0ff09");
        let all: Vec<u8> = (0..=255).collect();
        let expected: String = all.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex(&all), expected);
    }

    /// Run hashes and fingerprints address every cached artifact, so a sha2 upgrade must not
    /// move one bit of them. The SHA-256 test vectors are the published ones (FIPS 180-4);
    /// the definition and run hashes were computed with Python's `hashlib` over the bytes the
    /// functions document, and are what sha2 0.10 produced.
    #[test]
    fn digests_are_the_published_sha256() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(short_digest(b"abc"), "ba7816bf8f01cfea");

        let definition = definition_hash("def foo(): pass", "# no deps", "{}");
        assert_eq!(
            definition,
            "26a07870ac757b52a8565fcb435bb167839d472f86e972053434740f5b64bc04"
        );
        assert_eq!(
            run_hash(&definition, None, &[], None, None),
            "699d8363497b3100d20147fb913465bfc3faa6fdb71a34869310849720589891"
        );
        assert_eq!(
            run_hash(
                &definition,
                Some("AAPL"),
                &["b", "a"],
                Some(r#"{"n":1}"#),
                Some("TZ=UTC")
            ),
            "35e10f5c9d5e9e90a1713db5e67b82bbac2f873ee17d65e7547579a3614b5125"
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("abc");
        std::fs::write(&path, b"abc").unwrap();
        assert_eq!(file_sha256(&path).unwrap(), sha256_hex(b"abc"));
    }

    #[test]
    fn test_definition_hash_deterministic() {
        let h1 = definition_hash("def foo(): pass", "# no deps", "{}");
        let h2 = definition_hash("def foo(): pass", "# no deps", "{}");
        assert_eq!(h1, h2);
    }

    #[test]
    fn test_definition_hash_changes_with_source() {
        let h1 = definition_hash("def foo(): return 1", "", "{}");
        let h2 = definition_hash("def foo(): return 2", "", "{}");
        assert_ne!(h1, h2);
    }

    #[test]
    fn test_run_hash_with_partition() {
        let def_h = definition_hash("def foo(): pass", "", "{}");
        let h1 = run_hash(&def_h, Some("AAPL"), &[], None, None);
        let h2 = run_hash(&def_h, Some("MSFT"), &[], None, None);
        assert_ne!(h1, h2);
    }

    #[test]
    fn test_run_hash_upstream_order_independent() {
        let def_h = definition_hash("def foo(): pass", "", "{}");
        let h1 = run_hash(&def_h, None, &["a", "b", "c"], None, None);
        let h2 = run_hash(&def_h, None, &["c", "a", "b"], None, None);
        assert_eq!(h1, h2); // sorted internally
    }
}
