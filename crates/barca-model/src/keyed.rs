//! Keyed partition sources: `partitions_from(source)` where `source` is unpartitioned and
//! returns a dict.
//!
//! The dict's keys are the partition keys. Each key of a consumer that names the source in its
//! own `partitions_from(...)` receives that key's value, under the parameter named after the
//! source (or the `inputs=` key that names it), and its run hash folds in that value's hash
//! and the source's run hash instead of the source's whole output. So one sensor call that
//! returns `{retailer: version}` for every retailer decides both the key set and which keys
//! changed: a key whose value is unchanged is served from cache, and so is everything
//! `partitions_from` chains below it.
//!
//! A consumer that takes the source's keys from a partitioned upstream
//! (`partitions_from(cleaned)` where `cleaned` is `partitions_from(source)`) gets the keys
//! only: what it reads, `cleaned`'s key, already carries the value in its run hash.
//!
//! **Value hash.** A value is hashed as canonical JSON: the value as barca reads it from the
//! source's JSON artifact, written back with object keys sorted at every level and no
//! whitespace ([`canonical_json`]). So reordering the keys of a nested dict, or of the source
//! dict itself, changes nothing. Integers outside 64 bits are read as floats.
//!
//! The source must be written as JSON. The worker checks a source's return value before
//! writing it (`python/barca/_worker.py`, `_check_partition_source`): a list or a dict, string
//! or integer keys (an integer is stringified, as JSON does), and JSON-serializable values; any
//! other value is a step error of the source naming the key or the type.

use serde_json::Value;
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;

/// One dict source a partitioned step expanded from.
#[derive(Debug)]
pub struct KeyedSource {
    /// The partition dimension its keys fill.
    pub dim: String,
    /// The source's node id.
    pub source_id: String,
    /// The source's JSON artifact, from which the worker reads each key's value.
    pub path: String,
    /// The parameter a key's value is passed as: the `inputs=` key that names the source, else
    /// the source's name. `None` for a consumer that takes the keys from a partitioned upstream
    /// (it gets no value, and the value is not folded into its run hash).
    pub param: Option<String>,
    /// Key -> hash of its value ([`value_hash`]).
    pub hashes: Arc<HashMap<String, String>>,
}

/// What a planned step has to do with keyed sources.
#[derive(Debug, Clone, Default)]
pub struct StepKeyed {
    /// Original key positions for a batched node, before worker bin-packing and cache
    /// filtering. Shared by its chunks so batch boundaries do not depend on pool size.
    pub order: Option<Arc<HashMap<String, usize>>>,
    /// The dict sources this step's keys were expanded from, once expanded.
    pub sources: Option<Arc<Vec<KeyedSource>>>,
    /// The step is an unpartitioned node that a `partitions_from(...)` reads: the worker checks
    /// what it returns is a list or a dict it can write as JSON.
    pub is_source: bool,
    /// Expanded from a source that returned no key (an empty list or dict): the step has
    /// nothing to run, and is kept only so what reads it finds it decided.
    pub no_keys: bool,
}

impl StepKeyed {
    pub fn remember_order(&mut self, keys: &[crate::PartitionKey]) {
        self.order = Some(Arc::new(
            keys.iter()
                .enumerate()
                .map(|(i, key)| (key.suffix(), i))
                .collect(),
        ));
    }

    /// The sources whose value this step receives (and whose value its run hash folds in).
    pub fn direct(&self) -> impl Iterator<Item = &KeyedSource> {
        self.sources
            .iter()
            .flat_map(|s| s.iter())
            .filter(|s| s.param.is_some())
    }
}

/// What a `partitions_from` source returned.
#[derive(Debug, PartialEq)]
pub enum SourceKeys {
    /// A list: its values are the keys (strings, and numbers in their JSON form), each once,
    /// at its first position.
    List(Vec<String>),
    /// A dict: its keys in artifact order, and each key's value hash.
    Keyed(Vec<String>, HashMap<String, String>),
}

/// Read a dict without sorting its keys. Values still use the same canonical hashes;
/// only scheduling order follows the producer's declaration (RFC-0013).
struct OrderedSource;
impl<'de> serde::de::Visitor<'de> for OrderedSource {
    type Value = SourceKeys;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a dict of partition key to value")
    }

    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<SourceKeys, M::Error> {
        let mut keys = Vec::new();
        let mut hashes = HashMap::new();
        while let Some((key, raw)) = map.next_entry::<String, Box<RawValue>>()? {
            let hash = raw_value_hash(&raw).map_err(serde::de::Error::custom)?;
            if !hashes.contains_key(&key) {
                keys.push(key.clone());
            }
            hashes.insert(key, hash);
        }
        Ok(SourceKeys::Keyed(keys, hashes))
    }
}

/// Read a source's JSON artifact text: a list of keys, or a dict of key -> value. Anything else
/// is an error in words naming the types a source may return.
pub fn read_source(text: &str) -> Result<SourceKeys, String> {
    match text.trim_start().as_bytes().first() {
        Some(b'[') => {
            let values: Vec<Value> =
                serde_json::from_str(text).map_err(|e| format!("its JSON cannot be read: {e}"))?;
            // A key the list repeats is one key, at its first position (#1342).
            let mut seen = std::collections::HashSet::new();
            Ok(SourceKeys::List(
                values
                    .into_iter()
                    .filter_map(|v| match v {
                        Value::String(s) => Some(s),
                        Value::Number(n) => Some(n.to_string()),
                        _ => None,
                    })
                    .filter(|key| seen.insert(key.clone()))
                    .collect(),
            ))
        }
        Some(b'{') => {
            let mut parser = serde_json::Deserializer::from_str(text);
            let source = serde::Deserializer::deserialize_map(&mut parser, OrderedSource)
                .map_err(|e| format!("its JSON cannot be read: {e}"))?;
            parser
                .end()
                .map_err(|e| format!("its JSON cannot be read: {e}"))?;
            Ok(source)
        }
        _ => {
            let what = match serde_json::from_str::<Value>(text) {
                Ok(Value::Null) => "None",
                Ok(Value::Bool(_)) => "a bool",
                Ok(Value::Number(_)) => "a number",
                Ok(Value::String(_)) => "a string",
                Ok(_) | Err(_) => "a value barca cannot read",
            };
            Err(format!(
                "returned {what}; a partitions_from source must return a list of keys or a \
                 dict of key -> value"
            ))
        }
    }
}

/// What a `partitions_from` source returned, held compactly: every key in one buffer and, for
/// a dict, the SHA-256 of each key's value as 32 bytes ([`value_hash`] is its hex). A step
/// that decides a window of keys at a time holds this once for a source, in place of a map of
/// two strings per key for every node that reads it (#656).
#[derive(Debug, Default, PartialEq)]
pub struct SourceDigests {
    text: String,
    /// Where each key ends in `text`.
    ends: Vec<u32>,
    /// A dict's value digests, in key order. `None` for a list.
    values: Option<Vec<[u8; 32]>>,
}

impl SourceDigests {
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// Key `i`, in the order [`read_source`] gives the keys.
    pub fn key(&self, i: usize) -> &str {
        let start = if i == 0 { 0 } else { self.ends[i - 1] as usize };
        &self.text[start..self.ends[i] as usize]
    }

    /// The hash of key `i`'s value ([`SourceKeys::Keyed`]'s), `None` for a list.
    pub fn value_hash(&self, i: usize) -> Option<String> {
        self.values.as_ref().map(|v| crate::hash::hex(&v[i]))
    }

    /// Whether the source returned a dict.
    pub fn is_keyed(&self) -> bool {
        self.values.is_some()
    }

    /// Whether two keys are the same string (a list may repeat one).
    pub fn has_repeated_key(&self) -> bool {
        let mut order: Vec<u32> = (0..self.len() as u32).collect();
        order.sort_unstable_by_key(|&i| self.key(i as usize));
        order
            .windows(2)
            .any(|pair| self.key(pair[0] as usize) == self.key(pair[1] as usize))
    }

    fn push_key(&mut self, key: &str) -> Result<(), String> {
        self.text.push_str(key);
        let end = u32::try_from(self.text.len())
            .map_err(|_| "has more than 4 GiB of keys".to_string())?;
        self.ends.push(end);
        Ok(())
    }
}

struct DigestSource<'a, F>(&'a mut F);
impl<'de, F> serde::de::Visitor<'de> for DigestSource<'_, F>
where
    F: FnMut(&str, Option<[u8; 32]>) -> Result<(), String>,
{
    type Value = bool;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a list of keys or a dict of partition key to value")
    }

    fn visit_seq<S: serde::de::SeqAccess<'de>>(self, mut sequence: S) -> Result<bool, S::Error> {
        while let Some(value) = sequence.next_element::<Value>()? {
            let key = match value {
                Value::String(key) => key,
                Value::Number(number) => number.to_string(),
                _ => continue,
            };
            (self.0)(&key, None).map_err(serde::de::Error::custom)?;
        }
        Ok(false)
    }

    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<bool, M::Error> {
        while let Some((key, raw)) =
            map.next_entry::<std::borrow::Cow<'de, str>, Box<RawValue>>()?
        {
            let value: Value = serde_json::from_str(raw.get())
                .map_err(|e| serde::de::Error::custom(format!("its JSON cannot be read: {e}")))?;
            let mut text = String::new();
            canonical_json(&value, &mut text);
            (self.0)(&key, Some(Sha256::digest(text.as_bytes()).into()))
                .map_err(serde::de::Error::custom)?;
        }
        Ok(true)
    }
}

/// [`read_source`], held as [`SourceDigests`]: the same keys in the same order, the same value
/// hashes and the same errors. A source that repeats a key keeps both entries here
/// ([`SourceDigests::has_repeated_key`] tells), where [`read_source`] keeps the first position
/// (and, of a dict, the last value). A reader that decides keys from this form removes the
/// repeats itself, as `barca_store::source_index` does.
pub fn read_source_digests(text: &str) -> Result<SourceDigests, String> {
    read_source_digests_from_reader(std::io::Cursor::new(text))
}

/// Read a source without holding its JSON text or its entire array of values. Each value
/// is discarded after its key or digest is recorded. The returned compact keys still grow
/// with the domain; this is not a bounded source index.
pub fn read_source_digests_from_reader(
    reader: impl std::io::Read,
) -> Result<SourceDigests, String> {
    let mut out = SourceDigests::default();
    let mut values = Vec::new();
    let keyed = visit_source_entries(reader, |key, digest| {
        out.push_key(key)?;
        if let Some(digest) = digest {
            values.push(digest);
        }
        Ok(())
    })?;
    out.values = keyed.then_some(values);
    Ok(out)
}

/// Visit source keys in artifact order, with their canonical value digests for a dict.
/// Only one JSON value is held at once. Returns whether the source is a dict, including
/// an empty dict. A callback error stops parsing; consumers may discard partial writes.
pub fn visit_source_entries(
    reader: impl std::io::Read,
    mut entry: impl FnMut(&str, Option<[u8; 32]>) -> Result<(), String>,
) -> Result<bool, String> {
    use std::io::{BufRead, Read};
    let mut reader = std::io::BufReader::new(reader);
    let first = loop {
        let bytes = reader
            .fill_buf()
            .map_err(|e| format!("its JSON cannot be read: {e}"))?;
        let whitespace = bytes
            .iter()
            .take_while(|b| matches!(b, b' ' | b'\n' | b'\r' | b'\t'))
            .count();
        let first = bytes.get(whitespace).copied();
        let exhausted = bytes.is_empty();
        reader.consume(whitespace);
        if first.is_some() || exhausted {
            break first;
        }
    };
    match first {
        Some(b'{') | Some(b'[') => {
            let mut parser = serde_json::Deserializer::from_reader(reader);
            let source = if first == Some(b'{') {
                serde::Deserializer::deserialize_map(&mut parser, DigestSource(&mut entry))
            } else {
                serde::Deserializer::deserialize_seq(&mut parser, DigestSource(&mut entry))
            }
            .map_err(|e| format!("its JSON cannot be read: {e}"))?;
            parser
                .end()
                .map_err(|e| format!("its JSON cannot be read: {e}"))?;
            Ok(source)
        }
        _ => {
            let mut text = String::new();
            reader
                .read_to_string(&mut text)
                .map_err(|e| format!("its JSON cannot be read: {e}"))?;
            // Keep the established diagnostic for a scalar or malformed source.
            read_source(&text).map(|_| false)
        }
    }
}

fn raw_value_hash(raw: &RawValue) -> Result<String, String> {
    let value: Value =
        serde_json::from_str(raw.get()).map_err(|e| format!("its JSON cannot be read: {e}"))?;
    Ok(value_hash(&value))
}

/// The hash of one key's value: SHA-256 of its canonical JSON ([`canonical_json`]), hex.
pub(crate) fn value_hash(value: &Value) -> String {
    let mut text = String::new();
    canonical_json(value, &mut text);
    crate::hash::hex(&Sha256::digest(text.as_bytes()))
}

/// `value` as JSON with object keys sorted at every level and no whitespace.
pub(crate) fn canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            out.push('{');
            for (i, (key, v)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key).unwrap_or_default());
                out.push(':');
                canonical_json(v, out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (i, v) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                canonical_json(v, out);
            }
            out.push(']');
        }
        scalar => out.push_str(&serde_json::to_string(scalar).unwrap_or_default()),
    }
}

/// What a key's value contributes to its run hash: the source's run hash and the value's hash.
/// The source's run hash covers its code, as for any input: editing the sensor re-runs every
/// key, as it re-runs everything that reads a sensor (`barca docs cache`).
pub fn token(source_run_hash: &str, value_hash: &str) -> String {
    format!("{source_run_hash}+value:{value_hash}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keyed(text: &str) -> (Vec<String>, HashMap<String, String>) {
        match read_source(text).unwrap() {
            SourceKeys::Keyed(keys, hashes) => (keys, hashes),
            other => panic!("not keyed: {other:?}"),
        }
    }

    #[test]
    fn a_list_gives_its_values_as_keys() {
        assert_eq!(
            read_source(r#"["a", 2, 1.5, null, {"x": 1}]"#).unwrap(),
            SourceKeys::List(vec!["a".into(), "2".into(), "1.5".into()])
        );
    }

    /// A key the list repeats is one key, at its first position (#1342). `1` and `"1"` are
    /// the same key: a number is a key in its JSON form.
    #[test]
    fn a_list_gives_a_repeated_key_once_at_its_first_position() {
        assert_eq!(
            read_source(r#"["b", "a", "b", 1, "1", "a", "c"]"#).unwrap(),
            SourceKeys::List(vec!["b".into(), "a".into(), "1".into(), "c".into()])
        );
    }

    #[test]
    fn a_dict_preserves_its_key_order_and_one_hash_per_value() {
        let (keys, hashes) = keyed(r#"{"r2": "b", "r1": "a", "r3": "a"}"#);
        assert_eq!(keys, ["r2", "r1", "r3"]);
        assert_eq!(hashes["r1"], hashes["r3"], "equal values hash alike");
        assert_ne!(hashes["r1"], hashes["r2"]);
    }

    #[test]
    fn a_keys_hash_depends_on_its_own_value_only() {
        let (_, before) = keyed(r#"{"r1": "a", "r2": "b"}"#);
        let (_, after) = keyed(r#"{"r1": "a", "r2": "c", "r9": "new"}"#);
        assert_eq!(before["r1"], after["r1"]);
        assert_ne!(before["r2"], after["r2"]);
    }

    #[test]
    fn the_hash_is_canonical_json() {
        // Key order and whitespace do not count, at any level.
        let (_, a) = keyed(r#"{"r1": {"b": 1, "a": [1, {"y": 2, "x": 3}]}}"#);
        let (_, b) = keyed(r#"{"r1":{"a":[1,{"x":3,"y":2}],"b":1}}"#);
        assert_eq!(a["r1"], b["r1"]);
        let mut text = String::new();
        canonical_json(
            &serde_json::json!({"b": 1, "a": [true, null, "é"]}),
            &mut text,
        );
        assert_eq!(text, r#"{"a":[true,null,"é"],"b":1}"#);
        // The hash is SHA-256 of that text.
        assert_eq!(
            value_hash(&serde_json::json!("a")),
            crate::hash::hex(&Sha256::digest(br#""a""#))
        );
    }

    #[test]
    fn types_and_values_are_told_apart() {
        let (_, h) = keyed(r#"{"int": 1, "str": "1", "float": 1.5, "list": [1], "null": null}"#);
        let mut all: Vec<&String> = h.values().collect();
        all.sort();
        all.dedup();
        assert_eq!(all.len(), 5);
    }

    #[test]
    fn anything_else_names_the_types_a_source_may_return() {
        for (text, what) in [
            ("null", "None"),
            ("3", "a number"),
            ("\"k\"", "a string"),
            ("true", "a bool"),
        ] {
            let err = read_source(text).unwrap_err();
            assert!(err.contains(what), "{err}");
            assert!(
                err.contains("a list of keys or a dict of key -> value"),
                "{err}"
            );
        }
    }

    #[test]
    fn compact_reader_handles_fragmented_input_and_ends_at_its_artifact() {
        struct Fragmented<'a>(&'a [u8]);
        impl std::io::Read for Fragmented<'_> {
            fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
                if out.is_empty() || self.0.is_empty() {
                    return Ok(0);
                }
                out[0] = self.0[0];
                self.0 = &self.0[1..];
                Ok(1)
            }
        }
        for text in [
            " \n\t[\"é\", 2, 1.5, null, {\"ignored\": [1, 2]}, \"é\"]",
            "{\"é\": {\"z\": 1, \"a\": [true, null]}, \"b\": 2}",
        ] {
            let expected = read_source_digests(text).unwrap();
            assert_eq!(
                read_source_digests_from_reader(Fragmented(text.as_bytes())).unwrap(),
                expected
            );
            let bytes = format!("{text} trailing pack entry");
            let reader = std::io::Read::take(std::io::Cursor::new(bytes), text.len() as u64);
            assert_eq!(read_source_digests_from_reader(reader).unwrap(), expected);
            assert!(read_source_digests_from_reader(Fragmented(bytes_of_truncated(text))).is_err());
        }
        for text in ["\u{000b}[1]", "\u{000c}{\"a\": 1}"] {
            assert!(read_source_digests_from_reader(text.as_bytes()).is_err());
        }
        fn bytes_of_truncated(text: &str) -> &[u8] {
            &text.as_bytes()[..text.len() - 1]
        }
    }

    /// The compact form says what [`read_source`] says: keys, order, value hashes, errors.
    #[test]
    fn the_compact_form_is_the_same_source() {
        for text in [
            r#"{"r2": "b", "r1": {"y": [1, 2], "x": null}, "r3": 1.5, "é": "ü"}"#,
            r#"  {"only": 1}"#,
            "{}",
            r#"["a", 2, 1.5, null, {"x": 1}, "a"]"#,
            "[]",
        ] {
            let compact = read_source_digests(text).unwrap();
            let keys: Vec<&str> = (0..compact.len()).map(|i| compact.key(i)).collect();
            match read_source(text).unwrap() {
                SourceKeys::List(expected) => {
                    // The compact form keeps a list's repeats; `read_source` drops them.
                    let mut seen = std::collections::HashSet::new();
                    let once: Vec<&str> =
                        keys.iter().copied().filter(|k| seen.insert(*k)).collect();
                    assert_eq!(once, expected, "{text}");
                    assert!(!compact.is_keyed());
                    assert_eq!(compact.value_hash(0), None);
                }
                SourceKeys::Keyed(expected, hashes) => {
                    assert_eq!(keys, expected, "{text}");
                    assert!(compact.is_keyed());
                    for (i, key) in keys.iter().enumerate() {
                        assert_eq!(compact.value_hash(i).as_ref(), hashes.get(*key), "{text}");
                    }
                }
            }
            assert_eq!(compact.is_empty(), keys.is_empty());
        }
        for text in ["null", "3", "{\"a\": ", "[1, ", "{\"a\": 1} x"] {
            assert_eq!(
                read_source_digests(text).unwrap_err(),
                read_source(text).unwrap_err(),
                "{text}"
            );
        }
        assert!(
            !read_source_digests(r#"["a", "b"]"#)
                .unwrap()
                .has_repeated_key()
        );
        assert!(
            read_source_digests(r#"["a", "b", "a"]"#)
                .unwrap()
                .has_repeated_key()
        );
        assert!(
            read_source_digests(r#"{"a": 1, "b": 2, "a": 3}"#)
                .unwrap()
                .has_repeated_key()
        );
    }

    #[test]
    fn the_token_carries_the_source_run_hash_and_the_value() {
        assert_eq!(token("abc", "def"), "abc+value:def");
        assert_ne!(token("abc", "def"), token("abd", "def"));
    }
}
