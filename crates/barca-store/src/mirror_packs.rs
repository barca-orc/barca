//! Where this machine keeps the packed local copies of results recorded in an artifact store:
//! the lookup a reader makes (`docs/engineering/artifact-packs.md`, "With a store").
//!
//! With a store a result's row records its object in the store, and its copy here (the
//! "mirror") is a file at the same relative path under the local artifact directory, or, once
//! `barca gc` packed it, a range of a pack file that the `mirror_packs` table names
//! (`barca_db::db::mirror_packs`). [`Index`] is that table read once, for the code that turns a
//! store location into the local path a reader opens.
//!
//! A packed mirror is used only when its pack holds the range and the digest it was packed
//! with is the digest the result is recorded with. Anything else reads as no local copy: the
//! caller goes on to the mirror's file, and fetches it from the store when it is not there. So
//! a database restored on another machine, a pack an older barca deleted as a leftover, and a
//! result computed again with other bytes all end at the store's object, never at wrong bytes.

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};

/// One packed mirror: 40 bytes, so that the index of 200,000 of them is about 12 MB.
#[derive(Debug, Clone, Copy)]
struct Slot {
    pack: u32,
    offset: u64,
    length: u32,
    /// The first half of the SHA-256 of the bytes.
    digest: [u8; 16],
    /// The bytes in the pack were hashed by this index and are the recorded ones.
    checked: bool,
}

/// One pack file an index names.
#[derive(Debug)]
struct PackFile {
    path: String,
    /// Opened on first use, with its size; `Some(None)`: it is not there.
    file: Option<Option<(std::fs::File, u64)>>,
}

/// The packed mirrors of one metadata database, by store location: the ones that were asked
/// for ([`Index::prepare`]), so a command that reads one key of an asset with 100,000 packed
/// ones reads one row of the table.
#[derive(Debug, Default)]
pub struct Index {
    /// The local artifact directory, below which a recorded place is read.
    root: String,
    /// Whether the table has any row: `None` until it was asked. With none, nothing is asked
    /// again.
    any: Option<bool>,
    /// The assets (the store location of their directory, with its `/`) whose rows are all
    /// here.
    whole: HashSet<String>,
    /// How many locations of an asset were looked up one by one so far.
    asked: HashMap<String, usize>,
    /// By [`key`] of the store location. Two locations with one key cannot lead to wrong
    /// bytes: a slot is used only when its digest is the one the asked result is recorded with.
    slots: HashMap<u128, Slot>,
    packs: Vec<PackFile>,
    pack_ids: HashMap<String, u32>,
    /// The store locations whose packed copy was found not to hold the recorded bytes.
    damaged: Vec<String>,
}

/// 128 bits of a store location.
fn key(store: &str) -> u128 {
    let mut a = std::collections::hash_map::DefaultHasher::new();
    store.hash(&mut a);
    let mut b = std::collections::hash_map::DefaultHasher::new();
    (store, 0x9e37_79b9_u32).hash(&mut b);
    (u128::from(a.finish()) << 64) | u128::from(b.finish())
}

/// The first 16 bytes a hex digest stands for.
fn half(sha256: &str) -> Option<[u8; 16]> {
    let hex = sha256.as_bytes().get(..32)?;
    let mut out = [0u8; 16];
    for (i, pair) in hex.chunks(2).enumerate() {
        out[i] = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(out)
}

/// `<store>/<asset>/` of the store location `<store>/<asset>/<hh>/<run_hash><ext>`.
fn asset_dir(store: &str) -> Option<&str> {
    let file = store.rfind('/')?;
    let hh = store[..file].rfind('/')?;
    Some(&store[..=hh])
}

/// Up to this many locations of one asset are looked up one by one, over the life of the
/// index; more, and the asset's rows are read in one pass.
const ONE_BY_ONE: usize = 32;

impl Index {
    /// An index over the packed mirrors of the environment whose local artifact directory is
    /// `local_root`, with nothing read yet: [`Index::prepare`] reads what is asked for. A place
    /// is recorded relative to that directory and read below it, so the index never names a
    /// file outside it.
    pub fn new(local_root: &std::path::Path) -> Self {
        Self {
            root: local_root.to_string_lossy().into_owned(),
            ..Self::default()
        }
    }

    /// Every packed mirror recorded in the metadata database at `db_path` (a test, a tool:
    /// a command reads what it asks for). Empty when there is no database or no table.
    pub async fn load(db_path: &str, local_root: &std::path::Path) -> Self {
        let root = local_root.to_string_lossy().into_owned();
        let mut out = Self::of(barca_db::db::mirror_packs::all_in(db_path, &root).await);
        out.root = root;
        out
    }

    pub fn of(mirrors: Vec<barca_db::db::mirror_packs::Mirror>) -> Self {
        let mut out = Self {
            any: Some(!mirrors.is_empty()),
            ..Self::default()
        };
        for m in mirrors {
            out.insert(&m.store_path, &m.place, &m.sha256);
        }
        out
    }

    fn insert(&mut self, store: &str, place: &str, sha256: &str) {
        let (Some(range), Some(digest)) = (barca_model::packs::packed(place), half(sha256)) else {
            return;
        };
        let Ok(length) = u32::try_from(range.length) else {
            return;
        };
        let pack = match self.pack_ids.get(range.pack) {
            Some(id) => *id,
            None => {
                let id = self.packs.len() as u32;
                self.packs.push(PackFile {
                    path: range.pack.to_string(),
                    file: None,
                });
                self.pack_ids.insert(range.pack.to_string(), id);
                id
            }
        };
        self.slots.insert(
            key(store),
            Slot {
                pack,
                offset: range.offset,
                length,
                digest,
                checked: false,
            },
        );
    }

    /// Read the packed mirrors of the store locations `stores`, which a caller is about to ask
    /// [`Index::place`] for, through `conn` (the connection its cache lookups already hold).
    /// A few locations of an asset are looked up one by one; more, and the asset's rows are
    /// read in one pass, once. A table without rows is asked once and never again, so an
    /// environment that packs nothing pays one statement per command. A read that fails
    /// leaves the locations unpacked as far as a reader can tell: they are read as files, and
    /// fetched from the store when those are not there.
    pub async fn prepare(&mut self, conn: &libsql::Connection, stores: &[&str]) {
        use barca_db::db::mirror_packs;
        if stores.is_empty() || self.any == Some(false) {
            return;
        }
        if self.any.is_none() {
            let any = mirror_packs::any(conn).await;
            self.any = Some(any);
            if !any {
                return;
            }
        }
        let mut by_asset: HashMap<&str, Vec<&str>> = HashMap::new();
        for store in stores {
            if let Some(dir) = asset_dir(store)
                && !self.whole.contains(dir)
            {
                by_asset.entry(dir).or_default().push(store);
            }
        }
        let root = self.root.clone();
        for (dir, stores) in by_asset {
            let asked = self.asked.entry(dir.to_string()).or_default();
            *asked += stores.len();
            if *asked <= ONE_BY_ONE {
                for store in stores {
                    if let Some(m) = mirror_packs::get(conn, &root, store).await {
                        self.insert(&m.store_path, &m.place, &m.sha256);
                    }
                }
                continue;
            }
            let read = mirror_packs::each_below(conn, &root, dir, |store, place, sha256| {
                self.insert(store, place, sha256);
            })
            .await;
            if read.is_ok() {
                self.whole.insert(dir.to_string());
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// Where the result recorded at the store location `store` with the digest `sha256` is
    /// packed on this machine, as a path every reader of a packed result takes
    /// (`<pack>#<offset>+<length><ext>`). `None` when it is not packed here, when its pack
    /// does not hold the range, or when the packed bytes are not the recorded ones (or the
    /// result has no recorded digest to tell).
    ///
    /// The bytes are read and hashed the first time a place is given out: a local copy that
    /// is a file is checked against the recorded digest before a step reads it
    /// (`store_sync::StoreSync::ensure_local`), and a packed one gets no less. A copy that
    /// does not hold the recorded bytes is forgotten by this index ([`Index::damaged`]), so
    /// the caller goes on as for a copy that is not here: the file, then the store. Results
    /// are at most 16 KiB, and a pack is opened once.
    pub fn place(&mut self, store: &str, sha256: Option<&str>) -> Option<String> {
        if self.slots.is_empty() {
            return None;
        }
        let key = key(store);
        let slot = *self.slots.get(&key)?;
        let sha256 = sha256?;
        if half(sha256)? != slot.digest {
            return None;
        }
        let pack = self.packs.get_mut(slot.pack as usize)?;
        let opened = pack.file.get_or_insert_with(|| {
            let file = std::fs::File::open(&pack.path).ok()?;
            let meta = file.metadata().ok().filter(|m| m.is_file())?;
            Some((file, meta.len()))
        });
        let (file, size) = opened.as_ref()?;
        if *size < slot.offset.saturating_add(u64::from(slot.length)) {
            return None;
        }
        if !slot.checked {
            use std::os::unix::fs::FileExt;
            let mut bytes = vec![0u8; slot.length as usize];
            let held = file.read_exact_at(&mut bytes, slot.offset).is_ok()
                && barca_model::hash::sha256_hex(&bytes).eq_ignore_ascii_case(sha256);
            if !held {
                if self.damaged.is_empty() {
                    barca_model::errln!(
                        "[barca] warning: a packed local copy does not hold the bytes its \
                         result records ({}); it is not used, and the result is read from the \
                         artifact store",
                        pack.path
                    );
                }
                self.slots.remove(&key);
                self.damaged.push(store.to_string());
                return None;
            }
            if let Some(slot) = self.slots.get_mut(&key) {
                slot.checked = true;
            }
        }
        let ext = &store[store.rfind('.')?..];
        Some(barca_model::packs::range_path(
            &pack.path,
            slot.offset,
            u64::from(slot.length),
            ext,
        ))
    }

    /// The store locations whose packed copy [`Index::place`] found damaged.
    pub fn damaged(&self) -> &[String] {
        &self.damaged
    }
}

/// The local path a reader opens for the result recorded at the store location `store` with
/// the digest `sha256`, whose mirror file would be `mirror`: the place of its packed copy when
/// this machine holds one ([`Index::place`]), else `mirror` itself, there or not.
pub fn local_path(
    index: &mut Index,
    store: &str,
    sha256: Option<&str>,
    mirror: &std::path::Path,
) -> String {
    index
        .place(store, sha256)
        .unwrap_or_else(|| mirror.to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use barca_db::db::mirror_packs::Mirror;
    use barca_model::packs::{Entry, Writer};

    #[test]
    fn a_packed_mirror_is_used_only_with_its_pack_and_its_digest() {
        let dir = tempfile::tempdir().unwrap();
        let bytes = b"{\"k\": 1}";
        let sha256 = barca_model::hash::sha256_hex(bytes);
        let mut w = Writer::create(&dir.path().join("a").join("packs")).unwrap();
        let at = w
            .append(
                &Entry {
                    run_hash: "ab12".to_string(),
                    format: "json".to_string(),
                    length: bytes.len() as u64,
                    sha256: sha256.clone(),
                },
                bytes,
            )
            .unwrap();
        let pack = w.finish().unwrap();
        let pack = pack.to_str().unwrap();
        let place = barca_model::packs::range_path(pack, at, bytes.len() as u64, ".json");
        let store = "s3://b/r/a/ab/ab12.json";
        let gone = "s3://b/r/a/cd/cd34.json";
        let mut index = Index::of(vec![
            Mirror {
                store_path: store.to_string(),
                place: place.clone(),
                sha256: sha256.clone(),
            },
            // Its pack is not on this machine (a database restored from another one).
            Mirror {
                store_path: gone.to_string(),
                place: format!("{}/a/packs/0-none.pack#13+8.json", dir.path().display()),
                sha256: sha256.clone(),
            },
        ]);
        assert_eq!(index.len(), 2);
        assert_eq!(index.place(store, Some(&sha256)), Some(place.clone()));
        assert_eq!(barca_model::packs::read(&place).unwrap(), bytes);
        // Recorded with another digest (computed again, other bytes), or with none.
        assert_eq!(index.place(store, Some(&"0".repeat(64))), None);
        assert_eq!(index.place(store, None), None);
        assert_eq!(index.place(gone, Some(&sha256)), None);
        assert_eq!(index.place("s3://b/r/a/ef/ef56.json", Some(&sha256)), None);
        let mirror = std::path::Path::new("/l/a/ab/ab12.json");
        assert_eq!(local_path(&mut index, store, Some(&sha256), mirror), place);
        assert_eq!(
            local_path(&mut index, gone, Some(&sha256), mirror),
            "/l/a/ab/ab12.json"
        );
        assert!(Index::default().place(store, Some(&sha256)).is_none());
    }

    #[tokio::test]
    async fn an_index_reads_only_what_it_is_asked_for() {
        crate::leave_source_tree();
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("m.db").to_str().unwrap().to_string();
        barca_db::db::init_db(&db_path).await.unwrap();
        let (_db, conn) = barca_db::db::open_conn(&db_path).await.unwrap();
        let root = dir.path().join("artifacts");
        let digest = "ab".repeat(32);

        // No row: asked once, and nothing after that.
        let mut index = Index::new(&root);
        index.prepare(&conn, &["s3://b/r/a/00/k0.json"]).await;
        assert_eq!(index.any, Some(false));

        let at = |asset: &str, i: usize| format!("s3://b/r/{asset}/{:02x}/k{i}.json", i % 256);
        for asset in ["a", "b"] {
            for i in 0..100 {
                conn.execute(
                    "INSERT INTO mirror_packs (store_path, place, sha256, through) \
                     VALUES (?1, ?2, ?3, 1)",
                    (
                        at(asset, i),
                        format!("{asset}/packs/1-x.pack#{}+10.json", 13 + 150 * i),
                        digest.clone(),
                    ),
                )
                .await
                .unwrap();
                // A reader uses an entry only for a result that is live.
                conn.execute(
                    "INSERT INTO materializations (node_id, run_hash, artifact_path, \
                     artifact_format, artifact_size_bytes, status, output_hash) \
                     VALUES (?1, ?2, ?3, 'json', 10, 'success', ?4)",
                    (
                        format!("p.py:{asset}[k={i}]"),
                        format!("k{i}"),
                        at(asset, i),
                        digest.clone(),
                    ),
                )
                .await
                .unwrap();
            }
        }
        // Still nothing for the index that saw an empty table: a command sees one state.
        index.prepare(&conn, &[&at("a", 1)]).await;
        assert!(index.is_empty());

        // A few locations: those rows only.
        let mut index = Index::new(&root);
        let (one, two) = (at("a", 1), at("a", 2));
        index
            .prepare(&conn, &[&one, &two, "s3://b/r/a/zz/none.json"])
            .await;
        assert_eq!(index.len(), 2);
        assert!(index.whole.is_empty());
        // The place is below the root the index was made with; its pack is not there.
        assert_eq!(
            index.packs[0].path,
            format!("{}/a/packs/1-x.pack", root.display())
        );
        assert_eq!(index.place(&one, Some(&digest)), None);

        // Many of one asset: that asset whole, once, and not the other.
        let many: Vec<String> = (0..60).map(|i| at("a", i)).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        index.prepare(&conn, &many).await;
        assert_eq!(index.len(), 100);
        assert!(index.whole.contains("s3://b/r/a/"));
        index.prepare(&conn, &[&at("b", 5)]).await;
        assert_eq!(index.len(), 101);

        // One by one adds up: past the bound the asset is read whole.
        for i in 0..ONE_BY_ONE {
            index.prepare(&conn, &[&at("b", i)]).await;
        }
        assert_eq!(index.len(), 200);
        assert!(index.whole.contains("s3://b/r/b/"));
    }
}
