//! Pack files: many small results in one file, and the one place a recorded artifact path is
//! read through (`docs/engineering/artifact-packs.md`).
//!
//! A worker writes one file per result (a "loose" result). `barca gc` later copies the small
//! results of a partitioned asset into pack files and repoints their rows, so 100,000 results of
//! 20 bytes are a few files, not 100,000. A packed result is recorded as a range of its pack:
//!
//! ```text
//! <artifacts>/<asset>/packs/<id>.pack#<offset>+<length><ext>
//! ```
//!
//! `<offset>` and `<length>` are the result's own bytes (after its entry header), and `<ext>` is
//! its format's extension, so code that takes the format from a path's extension reads a packed
//! path as it reads a loose one. `barca._packs` is the Python reader of the same form.
//!
//! **The file.** [`MAGIC`], then one entry per result: a header line ([`Entry`]: run hash,
//! format, length and SHA-256, separated by spaces), the result's bytes, and a newline. A pack is written
//! to a temporary file beside it, synced and renamed into place ([`Writer`]), and never changed
//! afterwards: a pack that exists is whole. It describes itself ([`entries`]), so its results
//! can be listed and checked without the metadata database.
//!
//! **Reading.** [`is_file`], [`read`], [`read_to_string`], [`open`] and [`len`] take a recorded
//! path, loose or packed. Code that reads an artifact's bytes on this machine goes through
//! them, never through `std::fs` on the recorded string.

use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// The first bytes of every pack file.
pub const MAGIC: &[u8] = b"barca-pack 1\n";

/// The directory of an asset's packs, beside its two-character result directories.
pub const PACKS_DIR: &str = "packs";

/// What a pack file's name ends with.
pub const PACK_SUFFIX: &str = ".pack";

/// What marks a recorded path as a range of a pack.
const RANGE_MARK: &str = ".pack#";

/// A result in a pack file, as its row records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Packed<'a> {
    /// The pack file, spelled as recorded.
    pub pack: &'a str,
    /// Where the result's bytes start in it.
    pub offset: u64,
    pub length: u64,
    /// The format's extension, with its dot (`.json`).
    pub ext: &'a str,
}

/// The pack range a recorded artifact path names, when it names one.
pub fn packed(recorded: &str) -> Option<Packed<'_>> {
    let (pack, range) = recorded.rsplit_once('#')?;
    if !pack.ends_with(PACK_SUFFIX) || recorded.contains("://") {
        return None;
    }
    let (offset, rest) = range.split_once('+')?;
    let dot = rest.find('.')?;
    let (length, ext) = rest.split_at(dot);
    if ext.len() < 2 || !ext[1..].bytes().all(|b| b.is_ascii_lowercase()) {
        return None;
    }
    Some(Packed {
        pack,
        offset: offset.parse().ok()?,
        length: length.parse().ok()?,
        ext,
    })
}

/// Whether `recorded` names a range of a pack (cheaper than [`packed`], for SQL-side filters
/// see `barca_db::db::packs`).
pub fn is_packed(recorded: &str) -> bool {
    recorded.contains(RANGE_MARK) && packed(recorded).is_some()
}

/// The recorded path of the result at `offset` of `pack`.
pub fn range_path(pack: &str, offset: u64, length: u64, ext: &str) -> String {
    format!("{pack}#{offset}+{length}{ext}")
}

impl Packed<'_> {
    /// Whether every byte of the result is in its pack.
    pub fn present(&self) -> bool {
        std::fs::metadata(self.pack)
            .is_ok_and(|m| m.is_file() && m.len() >= self.offset.saturating_add(self.length))
    }

    /// The result's bytes, as a reader that ends where the result does.
    pub fn open(&self) -> std::io::Result<std::io::Take<std::fs::File>> {
        let mut file = std::fs::File::open(self.pack)?;
        if file.metadata()?.len() < self.offset.saturating_add(self.length) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("the pack {} ends before this result does", self.pack),
            ));
        }
        file.seek(SeekFrom::Start(self.offset))?;
        Ok(file.take(self.length))
    }

    /// The result's bytes.
    pub fn read(&self) -> std::io::Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(self.length as usize);
        self.open()?.read_to_end(&mut bytes)?;
        Ok(bytes)
    }
}

/// The file on this disk that holds the bytes recorded at `recorded`: the pack of a packed
/// result, the path itself otherwise.
pub fn holder(recorded: &str) -> &Path {
    Path::new(packed(recorded).map_or(recorded, |p| p.pack))
}

/// Whether the artifact recorded at the local path `recorded` is there: a regular file, or a
/// range its pack holds in full.
pub fn is_file(recorded: &str) -> bool {
    match packed(recorded) {
        Some(range) => range.present(),
        None => Path::new(recorded).is_file(),
    }
}

/// The size of the artifact recorded at `recorded`, when it is there.
pub fn len(recorded: &str) -> Option<u64> {
    match packed(recorded) {
        Some(range) => range.present().then_some(range.length),
        None => std::fs::metadata(recorded)
            .ok()
            .filter(|m| m.is_file())
            .map(|m| m.len()),
    }
}

/// A reader over the artifact recorded at `recorded`, loose or packed.
pub fn open(recorded: &str) -> std::io::Result<std::io::Take<std::fs::File>> {
    match packed(recorded) {
        Some(range) => range.open(),
        None => Ok(std::fs::File::open(recorded)?.take(u64::MAX)),
    }
}

/// The bytes of the artifact recorded at `recorded`, loose or packed.
pub fn read(recorded: &str) -> std::io::Result<Vec<u8>> {
    match packed(recorded) {
        Some(range) => range.read(),
        None => std::fs::read(recorded),
    }
}

/// The artifact recorded at `recorded` as text, loose or packed.
pub fn read_to_string(recorded: &str) -> std::io::Result<String> {
    match packed(recorded) {
        Some(range) => String::from_utf8(range.read()?)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e)),
        None => std::fs::read_to_string(recorded),
    }
}

/// The SHA-256 of the artifact recorded at `recorded`, as lowercase hex.
pub fn sha256(recorded: &str) -> std::io::Result<String> {
    use sha2::{Digest, Sha256};
    let mut reader = open(recorded)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 16];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(crate::hash::hex(&hasher.finalize()))
}

/// The path the packed result recorded at `recorded` had as a file of its own, and has again
/// when it is fetched from an artifact store: `<asset>/<hh>/<run hash><ext>` beside its pack's
/// directory, the layout a worker writes (`barca._artifacts.resolve_artifact_path`). Read from
/// the entry's header in the pack, which names the run hash. `None` when `recorded` is not a
/// packed result or its pack cannot be read.
pub fn loose_path(recorded: &str) -> Option<String> {
    let range = packed(recorded)?;
    // The header line ends where the result's bytes start.
    let mut file = std::fs::File::open(range.pack).ok()?;
    let back = range.offset.min(512);
    file.seek(SeekFrom::Start(range.offset - back)).ok()?;
    let mut before = vec![0u8; back as usize];
    file.read_exact(&mut before).ok()?;
    let line = before.strip_suffix(b"\n")?;
    let start = line
        .iter()
        .rposition(|b| *b == b'\n')
        .map_or(0, |at| at + 1);
    let entry = Entry::parse(&before[start..])?;
    if entry.length != range.length || entry.run_hash.len() < 2 {
        return None;
    }
    let asset = Path::new(range.pack).parent()?.parent()?;
    let hh = entry.run_hash.get(..2)?;
    Some(format!(
        "{}/{hh}/{}{}",
        asset.to_str()?,
        entry.run_hash,
        range.ext
    ))
}

/// Where [`as_file`] writes packed results out, below `.barca/`: beside the copies `barca sql`
/// fetches, which `barca gc` evicts as leftovers once unused for a few minutes.
pub const UNPACKED_DIR: &str = "sql-cache/unpacked";

/// A real file holding the artifact recorded at `recorded`: the path itself unless it is
/// packed, else a copy under `root` (`<project>/.barca/sql-cache/unpacked`), written once: a
/// pack never changes, so a copy of the right size is the result. A reuse sets the copy's
/// modification time, which is what eviction orders these copies by. `barca._packs.as_file`
/// writes the same file.
pub fn as_file(recorded: &str, root: &Path) -> std::io::Result<String> {
    let Some(range) = packed(recorded) else {
        return Ok(recorded.to_string());
    };
    let pack = Path::new(range.pack);
    let name = pack
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(|n| n.strip_suffix(PACK_SUFFIX))
        .unwrap_or("pack");
    let asset = pack
        .parent()
        .and_then(Path::parent)
        .and_then(Path::file_name)
        .and_then(|n| n.to_str())
        .unwrap_or("asset");
    let dir = root.join(asset).join(name);
    let dest = dir.join(format!("{}+{}{}", range.offset, range.length, range.ext));
    let shown = dest.display().to_string();
    if std::fs::metadata(&dest).is_ok_and(|m| m.is_file() && m.len() == range.length) {
        // A reuse counts as a use.
        let _ = std::fs::File::options()
            .write(true)
            .open(&dest)
            .and_then(|f| f.set_modified(std::time::SystemTime::now()));
        return Ok(shown);
    }
    let bytes = range.read()?;
    std::fs::create_dir_all(&dir)?;
    let tmp = PathBuf::from(format!("{}.{}.tmp", dest.display(), std::process::id()));
    let written = std::fs::write(&tmp, bytes).and_then(|()| std::fs::rename(&tmp, &dest));
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written.map(|()| shown)
}

/// One result of a pack: the header line before its bytes,
/// `<run hash> <format> <length> <sha256>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The run hash of the result: with its asset's directory, what names its row.
    pub run_hash: String,
    /// `json` or `pickle`.
    pub format: String,
    /// The result's bytes.
    pub length: u64,
    /// SHA-256 of those bytes, lowercase hex.
    pub sha256: String,
}

impl Entry {
    fn line(&self) -> String {
        format!(
            "{} {} {} {}\n",
            self.run_hash, self.format, self.length, self.sha256
        )
    }

    fn parse(line: &[u8]) -> Option<Self> {
        let line = std::str::from_utf8(line).ok()?.strip_suffix('\n')?;
        let mut parts = line.split(' ');
        let entry = Self {
            run_hash: parts.next()?.to_string(),
            format: parts.next()?.to_string(),
            length: parts.next()?.parse().ok()?,
            sha256: parts.next()?.to_string(),
        };
        (parts.next().is_none() && !entry.run_hash.is_empty()).then_some(entry)
    }

    /// The bytes this entry takes in its pack: its header line, its result and the newline
    /// after it.
    pub fn bytes_in_pack(&self) -> u64 {
        self.line().len() as u64 + self.length + 1
    }
}

/// [`Entry::bytes_in_pack`] of a result of `length` bytes, from what its row records: the
/// SHA-256 is always 64 characters.
pub fn entry_bytes(run_hash: &str, format: &str, length: u64) -> u64 {
    (run_hash.len() + 1 + format.len() + 1 + length.to_string().len() + 1 + 64 + 1) as u64
        + length
        + 1
}

/// A pack being written: [`Writer::append`] each result, then [`Writer::finish`]. Dropped
/// before that, its temporary file is removed and no pack exists.
pub struct Writer {
    file: Option<std::io::BufWriter<std::fs::File>>,
    tmp: PathBuf,
    dest: PathBuf,
    offset: u64,
}

static NEXT_PACK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A name no other pack has: the second it was made, and a token of this process and moment.
fn new_id() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let n = NEXT_PACK.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let token = crate::hash::sha256_hex(
        format!("{}:{}:{n}", std::process::id(), now.as_nanos()).as_bytes(),
    );
    format!("{}-{}", now.as_secs(), &token[..12])
}

impl Writer {
    /// Start a pack in `dir` (an asset's `packs/` directory, created if it is not there).
    pub fn create(dir: &Path) -> std::io::Result<Self> {
        if !dir.is_dir() {
            std::fs::create_dir_all(dir)?;
            // The new directory's own entry survives a crash only once its parent is synced.
            if let Some(parent) = dir.parent() {
                std::fs::File::open(parent).and_then(|d| d.sync_all())?;
            }
        }
        let id = new_id();
        let dest = dir.join(format!("{id}{PACK_SUFFIX}"));
        let tmp = dir.join(format!(".{id}{PACK_SUFFIX}.tmp"));
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        let mut file = std::io::BufWriter::with_capacity(1 << 20, file);
        file.write_all(MAGIC)?;
        Ok(Self {
            file: Some(file),
            tmp,
            dest,
            offset: MAGIC.len() as u64,
        })
    }

    /// Where the finished pack will be.
    pub fn path(&self) -> &Path {
        &self.dest
    }

    /// Bytes written so far.
    pub fn bytes(&self) -> u64 {
        self.offset
    }

    /// Add one result; returns the offset of its bytes in the pack.
    pub fn append(&mut self, entry: &Entry, bytes: &[u8]) -> std::io::Result<u64> {
        debug_assert_eq!(entry.length, bytes.len() as u64);
        let file = self.file.as_mut().expect("the pack is being written");
        if entry.run_hash.contains([' ', '\n']) || entry.format.contains([' ', '\n']) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "a run hash and a format have no space in them",
            ));
        }
        let header = entry.line().into_bytes();
        file.write_all(&header)?;
        let at = self.offset + header.len() as u64;
        file.write_all(bytes)?;
        file.write_all(b"\n")?;
        self.offset = at + bytes.len() as u64 + 1;
        Ok(at)
    }

    /// Sync the pack and rename it into place; returns its path. From here it never changes.
    pub fn finish(mut self) -> std::io::Result<PathBuf> {
        let file = self.file.take().expect("the pack is being written");
        let file = file.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&self.tmp, &self.dest)?;
        if let Some(dir) = self.dest.parent() {
            // The rename itself survives a crash only once the directory is synced.
            std::fs::File::open(dir).and_then(|d| d.sync_all())?;
        }
        Ok(self.dest.clone())
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if self.file.take().is_some() {
            let _ = std::fs::remove_file(&self.tmp);
        }
    }
}

/// Every entry of the pack at `path` with the offset of its bytes, checking the magic and that
/// each entry is whole. With `verify`, each entry's bytes are hashed against its header.
pub fn entries(path: &Path, verify: bool) -> std::io::Result<Vec<(Entry, u64)>> {
    use sha2::{Digest, Sha256};
    use std::io::BufRead;
    let bad = |why: String| std::io::Error::new(std::io::ErrorKind::InvalidData, why);
    let mut file = std::io::BufReader::with_capacity(1 << 20, std::fs::File::open(path)?);
    let mut magic = vec![0u8; MAGIC.len()];
    file.read_exact(&mut magic)
        .map_err(|_| bad(format!("{} is not a pack file", path.display())))?;
    if magic != MAGIC {
        return Err(bad(format!("{} is not a pack file", path.display())));
    }
    let mut at = MAGIC.len() as u64;
    let mut out = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        let n = file.read_until(b'\n', &mut line)?;
        if n == 0 {
            return Ok(out);
        }
        let entry = Entry::parse(&line)
            .ok_or_else(|| bad(format!("{}: bad entry at byte {at}", path.display())))?;
        at += n as u64;
        let mut bytes = vec![0u8; entry.length as usize + 1];
        file.read_exact(&mut bytes).map_err(|_| {
            bad(format!(
                "{}: the entry at byte {at} is cut short",
                path.display()
            ))
        })?;
        if bytes.pop() != Some(b'\n') {
            return Err(bad(format!(
                "{}: the entry at byte {at} does not end where its header says",
                path.display()
            )));
        }
        if verify && crate::hash::hex(&Sha256::digest(&bytes)) != entry.sha256 {
            return Err(bad(format!(
                "{}: the entry at byte {at} ({}) does not match its SHA-256",
                path.display(),
                entry.run_hash
            )));
        }
        let length = entry.length;
        out.push((entry, at));
        at += length + 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(node: &str, bytes: &[u8]) -> Entry {
        Entry {
            run_hash: crate::hash::sha256_hex(node.as_bytes()),
            format: "json".to_string(),
            length: bytes.len() as u64,
            sha256: crate::hash::sha256_hex(bytes),
        }
    }

    #[test]
    fn a_pack_range_is_parsed_and_anything_else_is_not() {
        let p = packed(".barca/artifacts/a/packs/1-ab.pack#570+15.json").unwrap();
        assert_eq!(p.pack, ".barca/artifacts/a/packs/1-ab.pack");
        assert_eq!((p.offset, p.length, p.ext), (570, 15, ".json"));
        assert_eq!(
            range_path(p.pack, 570, 15, ".json"),
            ".barca/artifacts/a/packs/1-ab.pack#570+15.json"
        );
        // A `#` earlier in the path (a project directory) is not the range's.
        let p = packed("/home/me/x#1/.barca/artifacts/a/packs/1.pack#0+2.pkl").unwrap();
        assert_eq!(p.pack, "/home/me/x#1/.barca/artifacts/a/packs/1.pack");
        for not in [
            ".barca/artifacts/a/ab/abcd.json",
            "/home/me/x#1/.barca/artifacts/a/ab/abcd.json",
            "a.pack#1+2",
            "a.pack#1+2.",
            "a.pack#x+2.json",
            "a.pack#1+y.json",
            "a.pack#1+2.JSON",
            "s3://b/a.pack#1+2.json",
            "",
        ] {
            assert_eq!(packed(not), None, "{not}");
            assert!(!is_packed(not), "{not}");
        }
    }

    #[test]
    fn a_packed_result_names_the_file_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let packs = dir.path().join("asset").join(PACKS_DIR);
        let mut w = Writer::create(&packs).unwrap();
        let first = entry("a", b"{}");
        let second = entry("b", b"[1, 2]");
        let at_first = w.append(&first, b"{}").unwrap();
        let at_second = w.append(&second, b"[1, 2]").unwrap();
        let pack = w.finish().unwrap();
        let pack = pack.to_str().unwrap();
        let asset = dir.path().join("asset");
        for (e, at, len) in [(&first, at_first, 2), (&second, at_second, 6)] {
            assert_eq!(
                loose_path(&range_path(pack, at, len, ".json")).unwrap(),
                format!(
                    "{}/{}/{}.json",
                    asset.display(),
                    &e.run_hash[..2],
                    e.run_hash
                )
            );
        }
        // Not where an entry starts, or not the entry's length: no answer.
        assert_eq!(
            loose_path(&range_path(pack, at_second + 1, 5, ".json")),
            None
        );
        assert_eq!(loose_path(&range_path(pack, at_second, 5, ".json")), None);
        assert_eq!(loose_path(&format!("{}/ab/x.json", asset.display())), None);
    }

    #[test]
    fn a_written_pack_is_read_by_range_and_lists_itself() {
        let dir = tempfile::tempdir().unwrap();
        let packs = dir.path().join("asset").join(PACKS_DIR);
        let mut writer = Writer::create(&packs).unwrap();
        let results: Vec<(String, Vec<u8>)> = (0..50)
            .map(|i| {
                (
                    format!("p.py:a[k={i}]"),
                    format!("{{\"i\": {i}}}").into_bytes(),
                )
            })
            .chain([("p.py:a[k=empty]".to_string(), Vec::new())])
            .chain([("p.py:a[k=\"new\nline\"]".to_string(), b"\n\n{}\n".to_vec())])
            .collect();
        let mut offsets = Vec::new();
        for (node, bytes) in &results {
            offsets.push(writer.append(&entry(node, bytes), bytes).unwrap());
        }
        // Nothing is at the final path until the pack is whole.
        assert!(!writer.path().exists());
        let pack = writer.finish().unwrap();
        assert_eq!(
            std::fs::read_dir(&packs).unwrap().count(),
            1,
            "no temporary file is left"
        );
        let spelled = pack.display().to_string();
        for ((node, bytes), offset) in results.iter().zip(&offsets) {
            let recorded = range_path(&spelled, *offset, bytes.len() as u64, ".json");
            assert!(is_file(&recorded), "{node}");
            assert_eq!(len(&recorded), Some(bytes.len() as u64));
            assert_eq!(&read(&recorded).unwrap(), bytes, "{node}");
            assert_eq!(sha256(&recorded).unwrap(), crate::hash::sha256_hex(bytes));
            assert_eq!(holder(&recorded), pack.as_path());
        }
        let listed = entries(&pack, true).unwrap();
        assert_eq!(listed.len(), results.len());
        let mut total = MAGIC.len() as u64;
        for ((listed, at), ((node, bytes), offset)) in
            listed.iter().zip(results.iter().zip(&offsets))
        {
            assert_eq!(listed.run_hash, crate::hash::sha256_hex(node.as_bytes()));
            assert_eq!(at, offset);
            assert_eq!(listed.length, bytes.len() as u64);
            assert_eq!(
                listed.bytes_in_pack(),
                entry_bytes(&listed.run_hash, &listed.format, listed.length)
            );
            total += listed.bytes_in_pack();
        }
        assert_eq!(std::fs::metadata(&pack).unwrap().len(), total);
    }

    #[test]
    fn a_range_past_the_end_of_its_pack_is_not_there() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = Writer::create(dir.path()).unwrap();
        let at = writer.append(&entry("n[k=1]", b"12345"), b"12345").unwrap();
        let pack = writer.finish().unwrap().display().to_string();
        assert!(is_file(&range_path(&pack, at, 5, ".json")));
        let past = range_path(&pack, at, 500, ".json");
        assert!(!is_file(&past));
        assert_eq!(len(&past), None);
        assert!(read(&past).is_err());
        let gone = range_path(&format!("{pack}.gone.pack"), at, 5, ".json");
        assert!(!is_file(&gone));
        assert!(read(&gone).is_err());
    }

    #[test]
    fn a_pack_dropped_before_it_is_finished_leaves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = Writer::create(dir.path()).unwrap();
        writer.append(&entry("n[k=1]", b"1"), b"1").unwrap();
        drop(writer);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn a_damaged_pack_is_reported_not_read() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = Writer::create(dir.path()).unwrap();
        writer.append(&entry("n[k=1]", b"12345"), b"12345").unwrap();
        let pack = writer.finish().unwrap();
        let whole = std::fs::read(&pack).unwrap();
        let cut = dir.path().join("cut.pack");
        std::fs::write(&cut, &whole[..whole.len() - 3]).unwrap();
        assert!(entries(&cut, false).is_err());
        let mut changed = whole.clone();
        let last = changed.len() - 3;
        changed[last] ^= 1;
        let flipped = dir.path().join("flipped.pack");
        std::fs::write(&flipped, &changed).unwrap();
        assert!(entries(&flipped, false).is_ok());
        assert!(entries(&flipped, true).is_err());
        std::fs::write(dir.path().join("not.pack"), b"hello").unwrap();
        assert!(entries(&dir.path().join("not.pack"), false).is_err());
    }

    #[test]
    fn a_packed_result_is_written_out_once_as_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = Writer::create(&dir.path().join("f.py--a").join(PACKS_DIR)).unwrap();
        let at = writer
            .append(&entry("n[k=1]", b"[1, 2]"), b"[1, 2]")
            .unwrap();
        let pack = writer.finish().unwrap().display().to_string();
        let recorded = range_path(&pack, at, 6, ".json");
        let root = dir.path().join("unpacked");
        let file = as_file(&recorded, &root).unwrap();
        assert!(file.ends_with(&format!("{at}+6.json")), "{file}");
        assert!(file.contains("f.py--a"), "{file}");
        assert_eq!(std::fs::read(&file).unwrap(), b"[1, 2]");
        // Written once: asked again, the same file is returned, not written again.
        std::fs::write(&file, b"[9, 9]").unwrap();
        assert_eq!(as_file(&recorded, &root).unwrap(), file);
        assert_eq!(std::fs::read(&file).unwrap(), b"[9, 9]");
        let beside = std::fs::read_dir(Path::new(&file).parent().unwrap()).unwrap();
        assert_eq!(beside.count(), 1);
        // A loose path is its own file.
        assert_eq!(as_file("a/b.json", &root).unwrap(), "a/b.json");
        // A range that is not there is an error, and leaves nothing behind.
        assert!(as_file(&range_path(&pack, at, 600, ".json"), &root).is_err());
    }

    #[test]
    fn loose_paths_read_as_before() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("abcd.json");
        std::fs::write(&file, b"[1]").unwrap();
        let recorded = file.display().to_string();
        assert!(is_file(&recorded));
        assert_eq!(len(&recorded), Some(3));
        assert_eq!(read_to_string(&recorded).unwrap(), "[1]");
        assert!(!is_file(&dir.path().display().to_string()));
        assert_eq!(len(&dir.path().display().to_string()), None);
    }
}
