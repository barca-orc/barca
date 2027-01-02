//! Local Parquet datasets share the Python publisher's Hive layout and ownership marker.
use crate::dataset_sinks::MARKER;
use barca_model::{SinkDecl, StepId};
use serde_json::{Value, json};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

fn segment(value: &str) -> String {
    if value.is_empty() {
        return "__HIVE_DEFAULT_PARTITION__".into();
    }
    let mut s = String::new();
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            s.push(b as char)
        } else {
            s.push_str(&format!("%{b:02X}"))
        }
    }
    s
}
fn level(d: &str, v: &str) -> io::Result<String> {
    if d.contains(['/', '\\']) || d.is_empty() {
        return Err(io::Error::other("invalid dataset dimension"));
    }
    Ok(format!("{d}={}", segment(v)))
}
fn ident(c: &str) -> String {
    format!("\"{}\"", c.replace('"', "\"\""))
}

// Write into an empty private directory. The auxiliary Hive level puts a strict
// upper bound on file size in rows and is removed before publishing.
fn write(source: &Path, stage: &Path, s: &SinkDecl) -> io::Result<()> {
    let mut partitions = s.partition_by.iter().map(|c| ident(c)).collect::<Vec<_>>();
    let mut projection = if s.dims.is_empty() {
        "*".to_owned()
    } else {
        format!(
            "COLUMNS(c -> c NOT IN ({}))",
            s.dims
                .iter()
                .map(|d| super::literal(d))
                .collect::<Vec<_>>()
                .join(",")
        )
    };
    if let Some(rows) = s.rows_per_file {
        let over = if partitions.is_empty() {
            String::new()
        } else {
            format!("PARTITION BY {}", partitions.join(","))
        };
        projection.push_str(&format!(
            ", (row_number() OVER ({over}) - 1) // {rows} AS __barca_file"
        ));
        partitions.push("__barca_file".into());
    }
    let (dest, options) = if partitions.is_empty() {
        (stage.join("part-0.parquet"), String::new())
    } else {
        (
            stage.to_owned(),
            format!(", PARTITION_BY ({})", partitions.join(",")),
        )
    };
    let stmt = format!(
        "SET threads=1; COPY (SELECT {projection} FROM read_parquet({}, hive_partitioning=false)) TO {} (FORMAT PARQUET{options})",
        super::literal(&source.to_string_lossy()),
        super::literal(&dest.to_string_lossy())
    );
    let mut cmd = tokio::process::Command::new("duckdb");
    cmd.args(["-batch", "-bail", "-init", "/dev/null", "-c", &stmt])
        .env_remove("BARCA_SERVER_TOKEN");
    let output = tokio::runtime::Handle::current()
        .block_on(barca_proc::helper_proc::run_to_output(
            cmd,
            None,
            Some(std::time::Duration::from_secs(300)),
        ))
        .map_err(|_| io::Error::other("DuckDB dataset writer failed or timed out"))?;
    if !output.status.success() {
        return Err(io::Error::other(
            String::from_utf8_lossy(&output.stderr).into_owned(),
        ));
    }
    if !partitions.is_empty() {
        normalize(stage, s.partition_by.len(), s.rows_per_file.is_some())?
    }
    Ok(())
}
fn normalize(dir: &Path, depth: usize, split: bool) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if depth > 0 {
            normalize(&path, depth - 1, split)?;
        } else if split {
            let n = path
                .file_name()
                .and_then(|p| p.to_str())
                .and_then(|s| s.strip_prefix("__barca_file="))
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| io::Error::other("invalid dataset shard"))?;
            fs::rename(
                path.join("data_0.parquet"),
                dir.join(format!("part-{n}.parquet")),
            )?;
            fs::remove_dir(path)?;
        } else if path.file_name().is_some_and(|n| n == "data_0.parquet") {
            fs::rename(path, dir.join("part-0.parquet"))?;
        }
    }
    Ok(())
}
fn marker(path: &Path) -> io::Result<Value> {
    Ok(serde_json::from_slice(&fs::read(path.join(MARKER))?)?)
}

fn same(a: &Path, b: &Path) -> io::Result<bool> {
    use std::io::Read;
    if !b.exists() || b.is_symlink() {
        return Ok(false);
    }
    if a.is_dir() {
        if !b.is_dir() || fs::read_dir(a)?.count() != fs::read_dir(b)?.count() {
            return Ok(false);
        }
        for e in fs::read_dir(a)? {
            let e = e?;
            if !same(&e.path(), &b.join(e.file_name()))? {
                return Ok(false);
            }
        }
        return Ok(true);
    }
    if !b.is_file() || a.metadata()?.len() != b.metadata()?.len() {
        return Ok(false);
    }
    let (mut a, mut b) = (fs::File::open(a)?, fs::File::open(b)?);
    let (mut l, mut r) = ([0; 32768], [0; 32768]);
    loop {
        let n = a.read(&mut l)?;
        if n == 0 {
            return Ok(true);
        }
        b.read_exact(&mut r[..n])?;
        if l[..n] != r[..n] {
            return Ok(false);
        }
    }
}

pub fn publish(source: &Path, s: &SinkDecl, id: &str) -> io::Result<()> {
    let step = StepId::parse(id);
    let root = Path::new(s.path.trim_end_matches('/'));
    if root.file_name().is_none() || root.is_symlink() {
        return Err(io::Error::other("invalid dataset prefix"));
    }
    let parent = root
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let temp = tempfile::tempdir_in(parent)?;
    let stage = temp.path().join("new");
    fs::create_dir(&stage)?;
    write(source, &stage, s)?;
    let layout = json!({"barca_sink":1,"asset":step.base_id(),"dims":s.dims,"partition_by":s.partition_by,"format":"parquet","duckdb":true});
    let mut dest = root.to_owned();
    for d in &s.dims {
        dest.push(level(
            d,
            step.partition
                .get(d)
                .ok_or_else(|| io::Error::other("missing dataset dimension"))?,
        )?);
    }
    let lock = fs::File::open(parent)?;
    lock.lock()?;
    if root.exists() && fs::read_dir(root)?.next().is_some() {
        let old = marker(root)?;
        for key in ["barca_sink", "asset", "dims", "partition_by", "format"] {
            if old[key] != layout[key] {
                return Err(io::Error::other("dataset ownership or layout mismatch"));
            }
        }
    }
    if s.dims.is_empty() {
        fs::write(stage.join(MARKER), serde_json::to_vec(&layout)?)?;
    } else {
        fs::create_dir_all(root)?;
        if !root.join(MARKER).exists() {
            fs::write(root.join(MARKER), serde_json::to_vec(&layout)?)?;
        }
        let mut at = root.to_owned();
        for component in dest.strip_prefix(root).unwrap().components() {
            at.push(component);
            if at.is_symlink() {
                return Err(io::Error::other("symlink in dataset path"));
            }
        }
        fs::create_dir_all(dest.parent().unwrap())?;
    }
    if same(&stage, &dest)? {
        return Ok(());
    }
    let old = temp.path().join("old");
    if dest.exists() {
        fs::rename(&dest, &old)?;
    }
    if let Err(e) = fs::rename(stage, &dest) {
        if old.exists() && fs::rename(&old, &dest).is_err() {
            return Err(io::Error::other(format!(
                "dataset swap failed: {e}. Previous data in {}",
                temp.keep().display()
            )));
        }
        return Err(e);
    }
    Ok(())
}

pub(crate) fn prune(root: &Path, request: &Value) -> io::Result<u64> {
    let parent = root
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let lock = fs::File::open(parent)?;
    lock.lock()?;
    let mut data = marker(root)?;
    if root.is_symlink()
        || data["duckdb"] != true
        || data["barca_sink"] != 1
        || data["asset"] != request["asset"]
        || data["dims"] != request["dims"]
    {
        return Err(io::Error::other("dataset ownership mismatch"));
    }
    let dims: Vec<String> = serde_json::from_value(request["dims"].clone())?;
    let keys: Vec<Vec<String>> = serde_json::from_value(request["keys"].clone())?;
    let mut keep = std::collections::HashSet::new();
    for key in keys {
        let mut p = root.to_owned();
        for (d, v) in dims.iter().zip(key) {
            p.push(level(d, &v)?);
        }
        keep.insert(p);
    }
    let mut paths = vec![root.to_owned()];
    for d in dims {
        let mut next = Vec::<PathBuf>::new();
        for dir in paths {
            for e in fs::read_dir(dir)? {
                let e = e?;
                if e.file_type()?.is_dir()
                    && e.file_name()
                        .to_string_lossy()
                        .starts_with(&format!("{d}="))
                {
                    next.push(e.path())
                }
            }
        }
        paths = next;
    }
    let mut removed = 0;
    for p in paths {
        if p != root && !keep.contains(&p) {
            fs::remove_dir_all(p)?;
            removed += 1
        }
    }
    data["keys_digest"] = request["digest"].clone();
    let tmp = tempfile::NamedTempFile::new_in(root)?;
    serde_json::to_writer(tmp.as_file(), &data)?;
    tmp.persist(root.join(MARKER))?;
    Ok(removed)
}
