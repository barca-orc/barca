"""Packed results (#1218), end to end on the real binary.

`barca gc` moves the small results of a partitioned asset into pack files. What a pass packs and
how it evicts is tested in Rust (`crates/barca-store/src/gc/tests/packs.rs`); these check what a
user depends on: every reader of a result reads a packed one, and a pass killed at any point
leaves every result readable and every row pointing at bytes that are there.
"""

import hashlib
import json
import os
import signal
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

import pytest
from barca import _packs
from barca.api import _find_binary

from . import helpers
from .helpers import RUN, clean_env

KEYS = 40

PIPELINE = """
from barca import asset, collect, partitions

KEYS = [str(i) for i in range(40)]
FACTOR = 1


@asset(partitions={"k": partitions(KEYS)})
def small(k: str) -> dict:
    return {"k": int(k), "v": int(k) * 2}


@asset(partitions={"k": partitions(KEYS)})
def pickled(k: str):
    return {1, 2, int(k) + 10}


@asset(partitions={"k": partitions(KEYS)}, inputs={"row": small})
def doubled(k: str, row: dict) -> int:
    return row["v"] * FACTOR


@asset(inputs={"rows": collect(small), "sets": collect(pickled)})
def total(rows: list, sets: list) -> dict:
    return {"v": sum(r["v"] for r in rows) * FACTOR, "sets": sum(len(s) for s in sets)}
"""


def write(root: Path, *, keys: int = KEYS, factor: int = 1) -> None:
    source = PIPELINE.replace("range(40)", f"range({keys})").replace(
        "FACTOR = 1", f"FACTOR = {factor}"
    )
    (root / "pipeline.py").write_text(source)


def barca(cwd: Path, *args: str, code: int | None = 0, **extra: str) -> subprocess.CompletedProcess:
    # Packing is on by default (`[cache] pack_small`); nothing here sets it.
    env = clean_env(**{"BARCA_PROGRESS_SECS": "0", **extra})
    proc = helpers.barca(cwd, *args, env=env)
    if code is not None:
        assert proc.returncode == code, (
            f"barca {' '.join(args)}: exit {proc.returncode}\nstdout: {proc.stdout}\n"
            f"stderr: {proc.stderr}"
        )
    return proc


def get(cwd: Path, *args: str, **extra: str) -> dict:
    return json.loads(barca(cwd, "get", "pipeline.py", "--json", *args, **extra).stdout)


def gc(cwd: Path, *args: str, **extra: str) -> dict:
    return json.loads(barca(cwd, "gc", "--json", *args, **extra).stdout)


def results(cwd: Path) -> list[tuple[str, str, str, int]]:
    """(node, recorded path, output hash, evicted) of every successful row."""
    with closing(sqlite3.connect(cwd / ".barca/metadata.db")) as conn:
        return conn.execute(
            "SELECT node_id, artifact_path, output_hash, evicted_at IS NOT NULL "
            "FROM materializations WHERE status = 'success' ORDER BY id"
        ).fetchall()


def loose_files(cwd: Path) -> list[Path]:
    return [
        p for p in (cwd / ".barca/artifacts").rglob("*") if p.is_file() and p.parent.name != "packs"
    ]


def pack_files(cwd: Path) -> list[Path]:
    return sorted((cwd / ".barca/artifacts").glob("*/packs/*"))


def assert_every_result_reads(cwd: Path) -> None:
    """No row that is not marked evicted points at bytes that are not there or not its own."""
    rows = results(cwd)
    assert rows
    for node, path, output_hash, evicted in rows:
        if evicted:
            continue
        data = _packs.read_any(cwd / path)
        assert hashlib.sha256(data).hexdigest() == output_hash, f"{node}: {path}"


@pytest.fixture
def packed(tmp_path: Path) -> Path:
    """A project whose keyed results `barca gc` has packed."""
    write(tmp_path)
    assert get(tmp_path)["steps_executed"] == 3 * KEYS + 1
    before = len(loose_files(tmp_path))
    assert before == 3 * KEYS + 1
    report = gc(tmp_path)
    assert report["packs"]["packed_results"] == 3 * KEYS, report["packs"]
    assert report["packs"]["packs_written"] == 3
    assert report["packs"]["skipped"] is None
    assert report["evicted_files"] == 0
    # One file is left as it was: `total` is not one key of a partitioned asset.
    assert [p.name.rsplit(".", 1)[1] for p in loose_files(tmp_path)] == ["json"]
    assert len(pack_files(tmp_path)) == 3
    return tmp_path


def test_a_packed_project_is_cached_and_every_row_reads(packed: Path):
    for node, path, _, _ in results(packed):
        assert _packs.is_packed(path) == ("[" in node), f"{node}: {path}"
    assert_every_result_reads(packed)
    out = get(packed)
    assert out["steps_executed"] == 0, out["steps"]
    # Request the scalar result explicitly. The last planned step depends
    # on phase boundaries and can be a partitioned sibling.
    total = json.loads(barca(packed, "get", "pipeline.py:total", "--json").stdout)
    assert total["steps_executed"] == 0
    assert (packed / total["final_output"]["_barca_artifact"]["path"]).is_file()
    # Nothing was written out again for a run that only checked its cache.
    assert len(loose_files(packed)) == 1
    # A second pass has nothing to do.
    again = gc(packed)
    assert again["packs"]["packed_results"] == 0
    assert again["packs"]["packs_written"] == 0


def test_get_prints_a_packed_value_and_gives_a_file_for_its_path(packed: Path):
    value = barca(packed, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    value = barca(packed, "get", "pipeline.py:pickled", "--partition", "k=7", "-o", "value")
    assert "17" in value.stdout
    # A path a caller is given is a file it can open.
    out = json.loads(
        barca(packed, "get", "pipeline.py:small", "--partition", "k=7", "--json").stdout
    )
    artifact = out["final_output"]["k=7"]["_barca_artifact"]
    assert artifact["size_bytes"] == 17
    assert not _packs.is_packed(artifact["path"])
    assert json.loads((packed / artifact["path"]).read_text()) == {"k": 7, "v": 14}


def test_a_worker_reads_packed_inputs(packed: Path):
    # A changed body of `doubled` and `total` recomputes them from the packed `small` and
    # `pickled`: per key, and collected.
    write(packed, factor=3)
    out = get(packed)
    assert out["status"] == "success"
    assert out["steps_executed"] == KEYS + 1, out["steps"]
    value = barca(packed, "get", "pipeline.py:total", "-o", "value")
    expected = sum(2 * i for i in range(KEYS)) * 3
    assert json.loads(value.stdout) == {"v": expected, "sets": 3 * KEYS}
    value = barca(packed, "get", "pipeline.py:doubled", "--partition", "k=9", "-o", "value")
    assert json.loads(value.stdout) == {"k=9": 54}


def test_status_sql_and_the_python_api_read_packed_results(packed: Path):
    status = json.loads(barca(packed, "status", "pipeline.py", "--json").stdout)
    nodes = {n["id"]: n for n in status["nodes"]}
    small = nodes["pipeline.py:small"]
    assert small["partitions"]["cached"] == KEYS and small["partitions"]["missing"] == 0
    # Its shape is read from the packed bytes.
    assert small["shape"] == {"keys": ["k", "v"], "type": "dict"}
    assert _packs.is_packed(small["last_materialization"]["artifact"])
    query = "SELECT sum(v) AS s, count(*) AS n FROM small"
    sql = barca(packed, "sql", query, "--json", code=None)
    if sql.returncode == 0:
        assert json.loads(sql.stdout)["rows"] == [
            {"s": sum(2 * i for i in range(KEYS)), "n": KEYS}
        ], sql.stdout
    else:
        assert "duckdb" in sql.stderr.lower(), sql.stderr
    code = (
        "import barca, json\n"
        "v = barca.get('pipeline.py:small', partition={'k': '11'}, cached_only=True)\n"
        "print(json.dumps(v))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=packed,
        env=clean_env(BARCA_PROGRESS_SECS="0"),
        capture_output=True,
        text=True,
        timeout=RUN,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout.strip().splitlines()[-1]) == {"k=11": {"k": 11, "v": 22}}


def test_packing_is_on_unless_turned_off(tmp_path: Path):
    write(tmp_path)
    empty = {
        "packed_results": 0,
        "packed_bytes": 0,
        "packs_written": 0,
        "packs_rewritten": 0,
        "packs_deleted": 0,
        "reclaimed_bytes": 0,
        "skipped": None,
    }
    proc = helpers.barca(tmp_path, "get", "pipeline.py", "--json", env=clean_env())
    assert proc.returncode == 0, proc.stderr
    # `BARCA_CACHE_PACK_SMALL=0` and `pack_small = false` turn it off: one file per result,
    # and gc says nothing of packs.
    off = tmp_path / "barca.toml"
    for env, toml in ((clean_env(BARCA_CACHE_PACK_SMALL="0"), ""), (clean_env(), "false")):
        off.write_text(f"[cache]\npack_small = {toml}\n" if toml else "")
        proc = helpers.barca(tmp_path, "gc", "--json", env=env)
        assert proc.returncode == 0, proc.stderr
        assert json.loads(proc.stdout)["packs"] == empty
        assert len(loose_files(tmp_path)) == 3 * KEYS + 1
        assert pack_files(tmp_path) == []
    # The variable wins over the file.
    proc = helpers.barca(
        tmp_path, "gc", "--json", "--dry-run", env=clean_env(BARCA_CACHE_PACK_SMALL="1")
    )
    assert json.loads(proc.stdout)["packs"]["packed_results"] == 3 * KEYS
    assert pack_files(tmp_path) == []
    # Neither set (the default): `barca gc` packs.
    off.unlink()
    proc = helpers.barca(tmp_path, "gc", "--json", env=clean_env())
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["packs"]["packed_results"] == 3 * KEYS
    assert len(loose_files(tmp_path)) == 1
    # Packed earlier, read with it off.
    proc = helpers.barca(
        tmp_path, "get", "pipeline.py", "--json", env=clean_env(BARCA_CACHE_PACK_SMALL="false")
    )
    assert json.loads(proc.stdout)["steps_executed"] == 0
    proc = helpers.barca(tmp_path, "gc", "--json", env=clean_env(BARCA_CACHE_PACK_SMALL="false"))
    assert json.loads(proc.stdout)["packs"] == empty
    assert len(pack_files(tmp_path)) == 3


def test_the_check_after_a_command_packs_an_asset_past_the_threshold(tmp_path: Path):
    # 1,000 small results of one asset are packed by the command that ends after they have
    # settled; the hook makes that at once.
    write(tmp_path, keys=4)
    get(tmp_path)  # the first look counts nothing
    write(tmp_path, keys=1100)
    out = barca(tmp_path, "get", "pipeline.py", "--json", BARCA_TEST_PACK_SETTLE_SECS="0")
    assert json.loads(out.stdout)["status"] == "success"
    if "packed " not in out.stderr:
        # The run that recorded them counted them; the next command packs.
        out = barca(tmp_path, "get", "pipeline.py", "--json", BARCA_TEST_PACK_SETTLE_SECS="0")
    assert "[barca] packed " in out.stderr, out.stderr
    assert len(loose_files(tmp_path)) < 3 * 1100
    assert pack_files(tmp_path)
    assert_every_result_reads(tmp_path)
    assert get(tmp_path)["steps_executed"] == 0


def test_gc_evicts_though_a_pack_cannot_be_written(tmp_path: Path):
    write(tmp_path)
    get(tmp_path)
    asset = tmp_path / ".barca/artifacts/pipeline.py--small"
    asset.chmod(0o555)
    try:
        # Not over a limit: the assets that can be packed are, and this one is a warning.
        proc = barca(tmp_path, "gc", "--json")
        report = json.loads(proc.stdout)
        assert "could not pack the small results of pipeline.py:small" in proc.stderr
        assert "failed to write a pack" in report["packs"]["skipped"]
        assert report["packs"]["packed_results"] == 2 * KEYS
        # Over one: gc frees space, which is what it was asked for.
        report = gc(tmp_path, "--max-size", "1KB")
    finally:
        asset.chmod(0o755)
    assert report["evicted_files"] >= KEYS, report["tiers"]
    assert not [p for p in loose_files(tmp_path) if p.parent.parent == asset]


def test_a_project_with_a_server_configured_is_not_packed(tmp_path: Path):
    write(tmp_path)
    get(tmp_path)
    (tmp_path / "barca.toml").write_text('[server]\nurl = "http://127.0.0.1:9"\n')
    report = gc(tmp_path, "--local")
    assert report["packs"]["packed_results"] == 0
    assert pack_files(tmp_path) == []
    assert len(loose_files(tmp_path)) == 3 * KEYS + 1


# ─── a pass that is killed ──────────────────────────────────────────────────


def recovers(cwd: Path) -> None:
    """After a killed pass: every result reads, nothing is computed again, and the next pass
    completes and leaves the same."""
    assert_every_result_reads(cwd)
    out = get(cwd)
    assert out["steps_executed"] == 0, out["steps"]
    report = gc(cwd)
    assert report["failed"] == []
    assert_every_result_reads(cwd)
    assert get(cwd)["steps_executed"] == 0
    # What the killed pass left half done (a pack no row names, a temporary file) is a
    # leftover: a `barca gc` that evicts leftovers (over the limit, or `--max-size off`) deletes
    # it once it is old enough not to be a pass at work.
    named = {
        (cwd / path.split("#")[0]).resolve()
        for _, path, _, evicted in results(cwd)
        if _packs.is_packed(path) and not evicted
    }
    assert named <= {p.resolve() for p in pack_files(cwd)}
    old = time.time() - 3600
    for path in pack_files(cwd):
        if path.resolve() not in named:
            os.utime(path, (old, old))
    assert gc(cwd, "--max-size", "off")["failed"] == []
    assert {p.resolve() for p in pack_files(cwd)} == named
    assert_every_result_reads(cwd)
    assert get(cwd)["steps_executed"] == 0


@pytest.mark.parametrize("point", ["after-pack-written", "after-repoint", "after-first-unlink"])
def test_a_pass_killed_while_packing_loses_nothing(tmp_path: Path, point: str):
    write(tmp_path)
    get(tmp_path)
    proc = barca(tmp_path, "gc", "--json", code=None, BARCA_TEST_PACK_CRASH=point)
    assert proc.returncode not in (0, 1, 2), proc.stderr
    rows = results(tmp_path)
    if point == "after-pack-written":
        assert not any(_packs.is_packed(path) for _, path, _, _ in rows)
        assert len(pack_files(tmp_path)) == 1, "the pack no row names is left for the next pass"
    else:
        assert any(_packs.is_packed(path) for _, path, _, _ in rows)
    recovers(tmp_path)


@pytest.mark.parametrize("point", ["after-rewrite-written", "after-rewrite-repoint"])
def test_a_pass_killed_while_rewriting_a_pack_loses_nothing(packed: Path, point: str):
    # More than half of one pack is dead: the next pass writes it again.
    with closing(sqlite3.connect(packed / ".barca/metadata.db")) as conn:
        conn.execute(
            "UPDATE materializations SET evicted_at = datetime('now') WHERE id IN ("
            "SELECT id FROM materializations WHERE node_id LIKE 'pipeline.py:pickled[%' "
            "ORDER BY id LIMIT ?)",
            (KEYS * 3 // 4,),
        )
        conn.commit()
    proc = barca(packed, "gc", "--json", code=None, BARCA_TEST_PACK_CRASH=point)
    assert proc.returncode not in (0, 1, 2), proc.stderr
    assert_every_result_reads(packed)
    recovers(packed)
    assert len(pack_files(packed)) == 3, pack_files(packed)
    # A key that was not evicted still reads from the pack written again.
    last = barca(
        packed, "get", "pipeline.py:pickled", "--partition", f"k={KEYS - 1}", "-o", "value"
    )
    assert str(KEYS + 9) in last.stdout


def test_a_pass_killed_at_any_moment_loses_nothing(tmp_path: Path):
    write(tmp_path, keys=1500)
    get(tmp_path)
    binary = _find_binary()
    env = clean_env(BARCA_PROGRESS_SECS="0")
    killed = 0
    for delay in (0.0, 0.01, 0.02, 0.04, 0.06, 0.09, 0.13, 0.2, 0.3):
        proc = subprocess.Popen(
            [binary, "gc", "--json"],
            cwd=tmp_path,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(delay)
        if proc.poll() is None:
            os.kill(proc.pid, signal.SIGKILL)
            killed += 1
        proc.wait(timeout=RUN)
        assert_every_result_reads(tmp_path)
    assert killed >= 3, "the pass ended before it could be killed"
    recovers(tmp_path)


# ─── the reader module ──────────────────────────────────────────────────────


def test_a_packed_path_parses_and_a_file_path_does_not(tmp_path: Path):
    pack = tmp_path / "a" / "packs" / "1-ab.pack"
    pack.parent.mkdir(parents=True)
    pack.write_bytes(b"barca-pack 1\nheader\n[1, 2]\n")
    ref = f"{pack}#20+6.json"
    assert _packs.parse(ref) == (str(pack), 20, 6)
    assert _packs.is_packed(ref) and _packs.exists(ref) and _packs.size(ref) == 6
    assert _packs.read(ref) == b"[1, 2]" == _packs.read_any(ref)
    assert _packs.open_binary(ref).read() == b"[1, 2]"
    for not_packed in (str(pack), "a/ab/abcd.json", "s3://bucket/x.pack#1+2.json", "x.pack#1+2"):
        assert _packs.parse(not_packed) is None, not_packed
    # A range past the end of its pack is not there.
    beyond = f"{pack}#20+600.json"
    assert not _packs.exists(beyond)
    with pytest.raises(FileNotFoundError):
        _packs.size(beyond)
    with pytest.raises(FileNotFoundError):
        _packs.read(beyond)
    assert not _packs.exists(f"{tmp_path}/gone.pack#0+1.json")


def test_as_file_writes_a_packed_result_out_once(tmp_path: Path):
    pack = tmp_path / "a" / "packs" / "1-ab.pack"
    pack.parent.mkdir(parents=True)
    pack.write_bytes(b"barca-pack 1\nheader\n[1, 2]\n")
    ref = f"{pack}#20+6.json"
    root = tmp_path / "out"
    dest = _packs.as_file(ref, str(root))
    assert Path(dest) == root / "a" / "1-ab" / "20+6.json"
    assert Path(dest).read_bytes() == b"[1, 2]"
    stamp = Path(dest).stat().st_ino
    assert _packs.as_file(ref, str(root)) == dest
    assert Path(dest).stat().st_ino == stamp, "a copy of the right size is reused"
    assert _packs.as_file("plain/file.json", str(root)) == "plain/file.json"
    assert [p.name for p in Path(dest).parent.iterdir()] == ["20+6.json"]


def test_sql_catalog_reads_one_packed_key_for_unnamed_view_columns(packed):
    result = barca(
        packed,
        "sql",
        "select table_name, column_name from information_schema.columns where table_schema = 'main' order by all",
        "--json",
    )
    columns = {(row["table_name"], row["column_name"]) for row in json.loads(result.stdout)["rows"]}
    assert ("small", "v") in columns, result.stdout
    assert ("small", "partition") in columns, result.stdout
    assert ("small", "not_fetched") not in columns, result.stdout
