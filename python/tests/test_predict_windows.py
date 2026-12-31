"""A prediction decides a `partitions_from` node a window of keys at a time (#656).

`barca status` and `barca get --dry-run` do not hold the keys of such a node: they decide
4,096 at a time and keep counts. Nothing they print may differ for it: these tests run each
command holding every key (`BARCA_TEST_PREDICT_WINDOW=0`, the prediction as it was) and in
windows of a few keys, at more than one pool size (the pool sets the chunks a node is
reported in), and compare the documents, after each change a prediction has to see: code
edited, keys added, removed and changed, a failed key, results whose files are gone.

Contract: specs/behavior/performance.md ("Predictions over many keys").
"""

import json
import re
import shutil
from pathlib import Path

import pytest

from .helpers import barca, clean_env

PIPELINE = """
import json
import pathlib

from barca import asset, collect, partitions_from, sensor, task

HERE = pathlib.Path(__file__).parent


def state() -> dict:
    return json.loads((HERE / "state.json").read_text())


@sensor()
def versions():
    return True, state()["versions"]


@sensor()
def names():
    return True, state()["names"]


@asset
def config() -> dict:
    return {"factor": 2}


@asset(partitions={"retailer": partitions_from(versions)}, inputs={"config": config})
def cleaned(retailer: str, versions: int, config: dict) -> dict:
    return {"value": versions * config["factor"]}


@asset(partitions={"retailer": partitions_from(cleaned)}, batch=4)
def scored(retailer: list[str], cleaned: dict[str, dict]) -> dict:
    if state()["fail"] in retailer:
        raise ValueError("no score")
    return {r: cleaned[r]["value"] * 3 for r in retailer}


@asset(partitions={"retailer": partitions_from(scored)})
def ranked(retailer: str, scored: int) -> int:
    return scored + 1


@asset(inputs={"scores": collect(scored)})
def total(scores: list) -> int:
    return sum(scores)


@task(inputs={"total": total})
def publish(total: int) -> int:
    return total


@asset(partitions={"name": partitions_from(names)})
def named(name: str) -> str:
    return name.upper()


@task(partitions={"name": partitions_from(named)})
def shipped(name: str, named: str) -> str:
    return named


@asset
def listing() -> list:
    return state()["listing"]


@asset(partitions={"item": partitions_from(listing)})
def listed(item: str) -> str:
    return item * 2
"""

KEYS = 23
STATE = {
    "versions": {f"r{i:02d}": 1 for i in range(KEYS)},
    "names": [f"n{i}" for i in range(9)],
    "listing": ["a", "b", "c", "d", "e"],
    "fail": "",
}

# (pool size, keys per window). A window of 0 holds every key.
WINDOWS = {"1": ("1", "4096"), "3": ("2", "7")}
COMMANDS = (
    ("status", "pipeline.py", "--json"),
    ("status", "ranked", "pipeline.py", "--json"),
    ("get", "pipeline.py", "--dry-run", "--json"),
    ("get", "total", "pipeline.py", "--dry-run", "--json"),
    ("get", "ranked", "named", "pipeline.py", "--dry-run", "--json"),
    ("run", "shipped", "publish", "pipeline.py", "--dry-run", "--json"),
    ("get", "cleaned", "pipeline.py", "--dry-run", "--json"),
)
# What differs between two reads of one project whatever they do.
TIMED = re.compile(r"seconds|elapsed|age|duration|^as_of$")


def scrub(value):
    if isinstance(value, dict):
        return {k: scrub(v) for k, v in value.items() if not TIMED.search(k)}
    if isinstance(value, list):
        return [scrub(v) for v in value]
    return value


def read(
    project: Path, args: tuple[str, ...], pool: str, window: str, stops: bool = False, code: int = 0
) -> tuple[dict, int]:
    """One command; its document and the windows it decided keys in. `stops` where the
    windows are expected to give up and the prediction to start again holding every key."""
    env = clean_env(BARCA_POOL_SIZE=pool, BARCA_TRACE_TIMING="1", BARCA_TEST_PREDICT_WINDOW=window)
    proc = barca(project, *args, env=env)
    assert proc.returncode == code, proc.stdout[-2000:] + proc.stderr[-4000:]
    if window != "0" and not stops:
        assert "windows stopped" not in proc.stderr, proc.stderr[-4000:]
    windows = re.findall(r"dry run: decided \(\d+ keys held, (\d+) windows,", proc.stderr)
    return scrub(json.loads(proc.stdout)), sum(int(n) for n in windows)


def same(project: Path, commands=COMMANDS, windowed: bool = True, stops: bool = False) -> None:
    """Every command prints by window what it prints holding every key. `windowed` is false
    where the keys cannot be read at all (a source whose file is gone), `stops` where the
    windows may give up on the way."""
    for args in commands:
        for pool, sizes in WINDOWS.items():
            held, none = read(project, args, pool, "0")
            assert none == 0, args
            for size in sizes:
                found, windows = read(project, args, pool, size, stops)
                assert windows > 0 or not windowed, (args, pool, size)
                assert found == held, (args, pool, size)


def get(project: Path, *args: str, ok=(0,)) -> None:
    proc = barca(project, "get", *args, "--json", env=clean_env(BARCA_POOL_SIZE="2"))
    assert proc.returncode in ok, proc.stdout[-2000:] + proc.stderr[-4000:]


def write(project: Path, **changes) -> None:
    (project / "state.json").write_text(json.dumps({**STATE, **changes}))


def edit(project: Path, old: str, new: str) -> None:
    source = project / "pipeline.py"
    text = source.read_text()
    assert old in text
    source.write_text(text.replace(old, new))


def lose(project: Path, node: str, every: int) -> int:
    """Delete every `every`th result file of `node`; how many were deleted."""
    files = sorted(
        p
        for p in (project / ".barca").rglob("*")
        if p.is_file() and "artifacts" in p.parts and any(node in part for part in p.parts)
    )
    gone = files[::every]
    for path in gone:
        path.unlink()
    return len(gone)


@pytest.fixture(scope="module")
def recorded(tmp_path_factory) -> Path:
    """The pipeline, run to the end once."""
    project = tmp_path_factory.mktemp("predict-windows") / "recorded"
    project.mkdir()
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(PIPELINE)
    write(project)
    get(project, "pipeline.py")
    return project


@pytest.fixture()
def project(recorded: Path, tmp_path: Path) -> Path:
    """The recorded project, put back as it was after the test."""
    kept = tmp_path / "kept"
    shutil.copytree(recorded, kept, symlinks=True)
    yield recorded
    shutil.rmtree(recorded)
    shutil.copytree(kept, recorded, symlinks=True)


def test_nothing_recorded(tmp_path):
    project = tmp_path / "new"
    project.mkdir()
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(PIPELINE)
    write(project)
    # No sensor has a value: the keys are not known, and nothing is decided by window.
    for args in COMMANDS:
        for window in ("0", "3"):
            read(project, args, "2", window)
        assert read(project, args, "2", "3")[0] == read(project, args, "2", "0")[0]
    # The sources recorded, and nothing of their keys.
    get(project, "versions", "names", "listing", "pipeline.py")
    same(project)


def test_as_recorded(project):
    same(project)


DECIDED = re.compile(
    r"dry run: decided \(\d+ keys held, (\d+) windows, \d+ run hashes after a window, "
    r"(\d+) KiB of page cache\)"
)


def test_a_windowed_prediction_keeps_a_small_page_cache(project):
    """Counted, not timed (#656): keys decided a window at a time are read from the metadata
    DB once, so the connection they are read through may keep 2 MiB of its pages, where a
    writer's keeps 32 MiB: at 200,000 keys an asset that cache was most of a dry run's
    memory. A dry run reads through the connection the process writes through, `status`
    through a view (2 MiB already); a prediction that holds every key reads as before."""

    def decided(args: tuple[str, ...], window: str) -> list[tuple[int, int]]:
        env = clean_env(BARCA_POOL_SIZE="2", BARCA_TRACE_TIMING="1")
        env["BARCA_TEST_PREDICT_WINDOW"] = window
        proc = barca(project, *args, env=env)
        assert proc.returncode == 0, proc.stderr[-4000:]
        found = [(int(w), int(kib)) for w, kib in DECIDED.findall(proc.stderr)]
        assert found, proc.stderr[-4000:]
        return found

    dry_run = ("get", "pipeline.py", "--dry-run", "--json")
    status = ("status", "pipeline.py", "--json")
    for args in (dry_run, status):
        for window in ("4096", "7"):
            for windows, kib in decided(args, window):
                assert (windows > 0, kib) == (True, 2048), (args, window, windows, kib)
    assert decided(dry_run, "0") == [(0, 32768)]
    assert decided(status, "0") == [(0, 2048)]


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('["value"] * 3', '["value"] * 5'),
        ("versions * config", "2 * versions * config"),
        ('{"factor": 2}', '{"factor": 4}'),
        ("scored + 1", "scored + 2"),
        ("name.upper()", "name.lower()"),
        ("item * 2", "item * 3"),
    ],
    ids=["scored", "cleaned", "config", "ranked", "named", "listed"],
)
def test_code_edited(project, old, new):
    edit(project, old, new)
    same(project)


def test_keys_added_removed_and_changed(project):
    versions = dict(STATE["versions"])
    versions["r99"] = 1
    versions["r00a"] = 4
    del versions["r07"]
    versions["r11"] = 6
    write(
        project,
        versions=versions,
        names=[*STATE["names"][2:], "zz", "aa"],
        listing=["e", "f", "a"],
    )
    # The edit alone: the recorded sources still name the old keys.
    same(project)
    get(project, "versions", "names", "listing", "pipeline.py")
    same(project)
    # Some of the new keys computed, in one node only.
    get(project, "cleaned", "pipeline.py")
    same(project)


def test_a_failed_key(project):
    versions = dict(STATE["versions"])
    versions["r12"] = 2
    versions["r13"] = 2
    write(project, versions=versions, fail="r12")
    get(project, "pipeline.py", ok=(1,))
    same(project)
    edit(project, "scored + 1", "scored + 2")
    same(project)


@pytest.mark.parametrize("node", ["cleaned", "scored", "ranked", "config", "named", "versions"])
def test_results_whose_files_are_gone(project, node):
    assert lose(project, node, 3) > 0
    same(project, windowed=node != "versions")


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('["value"] * 3', '["value"] * 5'),
        ("scored + 1", "scored + 2"),
        ("return sum(scores)", "return 1 + sum(scores)"),
        ("return named\n", "return named + named\n"),
    ],
    ids=["scored", "ranked", "total", "shipped"],
)
def test_what_runs_reads_results_whose_files_are_gone(project, old, new):
    """A step that runs needs what it reads: the keys above it whose files are gone run too,
    and what they read in turn."""
    edit(project, old, new)
    for node, every in (("cleaned", 2), ("scored", 3), ("named", 2), ("config", 1)):
        assert lose(project, node, every) > 0
        same(project)


def test_every_result_file_gone(project):
    shutil.rmtree(project / ".barca" / "artifacts")
    same(project, windowed=False)


ODD_KEYS = """
from barca import asset, collect, partitions_from


@asset
def source() -> list:
    return ["x]", "k=1,k=2", "a[b", "plain", "p=q"]


@asset(partitions={"k": partitions_from(source)})
def first(k: str) -> str:
    return k


@asset(partitions={"k": partitions_from(first)})
def second(k: str, first: str) -> str:
    return first + "!"
"""


def test_keys_a_step_id_does_not_read_back(tmp_path):
    """What changed for a key is told from its step id read back, which a key ending in `]`
    or holding `,name=` is not: such a key can be told against every key of its inputs.
    Indexed explanations preserve that answer without retaining the full domain."""
    project = tmp_path / "odd"
    project.mkdir()
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(ODD_KEYS)
    get(project, "pipeline.py")
    commands = (
        ("status", "pipeline.py", "--json"),
        ("get", "pipeline.py", "--dry-run", "--json"),
    )
    same(project, commands, windowed=True)
    edit(project, 'first + "!"', 'first + "?"')
    same(project, commands, windowed=True)
    document, _ = read(project, commands[1], "2", "4096")
    second = next(step for step in document["steps"] if step["id"].endswith(":second"))
    assert second["changed"] == ["code"]
    assert all(changed == ["code"] for changed in second["partitions"]["changed"].values())


TWO_UNKNOWN = """
from barca import asset, collect, partitions_from, sensor


@sensor()
def keys():
    return True, ["a", "b"]


@asset(partitions={"k": partitions_from(keys)})
def zeta(k: str) -> str:
    return k


@asset(partitions={"k": partitions_from(keys)})
def alpha(k: str) -> str:
    return k


@asset(partitions={"k": partitions_from(keys)})
def mid(k: str) -> str:
    return k


@asset(inputs={"z": collect(zeta), "m": collect(mid), "a": collect(alpha)})
def below(z: list, m: list, a: list) -> int:
    return len(z) + len(m) + len(a)
"""


def test_a_step_below_several_unknown_nodes_names_the_least(tmp_path):
    """Which input a step is said to depend on does not vary from one process to the next."""
    project = tmp_path / "unknown"
    project.mkdir()
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(TWO_UNKNOWN)
    details = set()
    for _ in range(8):
        document, _ = read(project, ("get", "pipeline.py", "--dry-run", "--json"), "2", "0")
        below = next(step for step in document["steps"] if step["id"].endswith(":below"))
        details.add(below["detail"])
    assert details == {"depends on 'alpha', whose partitions are not known until it runs"}


def test_a_wide_prediction_does_not_open_one_bitmap_file_per_chunk(tmp_path):
    resource = pytest.importorskip("resource")
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard != resource.RLIM_INFINITY and hard < 64:
        pytest.skip("requires a hard descriptor limit of at least 64")
    source = """
from barca import asset, partitions_from, sensor
@sensor()
def versions():
    return True, {f"k{i}": i for i in range(20)}
@asset(partitions={"key": partitions_from(versions)})
def first(key: str, versions: int) -> int:
    return versions
"""
    for i in range(100):
        source += f"""
@asset(partitions={{"key": partitions_from(first)}})
def child_{i}(key: str, first: int) -> int:
    return first
"""
    (tmp_path / "pipeline.py").write_text(source)
    get(tmp_path, "versions", "pipeline.py")

    def limit_descriptors():
        resource.setrlimit(resource.RLIMIT_NOFILE, (64, hard))

    documents = []
    for window in ("0", "7"):
        proc = barca(
            tmp_path,
            "get",
            "pipeline.py",
            "--dry-run",
            "--json",
            env=clean_env(
                BARCA_POOL_SIZE="2", BARCA_TEST_PREDICT_WINDOW=window, BARCA_TRACE_TIMING="1"
            ),
            preexec_fn=limit_descriptors,
        )
        assert proc.returncode == 0, proc.stderr
        if window != "0":
            assert "windows stopped" not in proc.stderr, proc.stderr
            assert any(
                int(n) > 0
                for n in re.findall(
                    r"dry run: decided \(\d+ keys held, (\d+) windows,", proc.stderr
                )
            ), proc.stderr
        documents.append(scrub(json.loads(proc.stdout)))
    assert documents[0] == documents[1]
    assert documents[1]["summary"] == {"cached": 0, "unknown": 2000, "will_run": 21}


@pytest.mark.parametrize(
    "refresh",
    [
        ("--refresh-all",),
        ("--refresh=cleaned",),
        ("--refresh=cleaned", "--no-cascade"),
        ("--refresh=cleaned,named",),
    ],
)
@pytest.mark.parametrize(
    "change", ["warm", "edited", "missing", "missing_downstream", "changed_key", "empty"]
)
def test_whole_asset_refresh_uses_windows_with_the_same_complete_report(project, refresh, change):
    same_refresh_reports(project, refresh, change)


def same_refresh_reports(project, refresh, change):
    if change == "edited":
        edit(
            project,
            'return {"value": versions * config["factor"]}',
            'return {"value": versions * config["factor"] + 1}',
        )
    elif change == "missing":
        assert lose(project, "cleaned", 3) > 0
    elif change == "missing_downstream":
        assert lose(project, "scored", 3) > 0
    elif change in ("changed_key", "empty"):
        versions = {**STATE["versions"], "r00": 2} if change == "changed_key" else {}
        write(project, versions=versions)
        get(project, "versions", "pipeline.py")
    commands = (
        ("get", "pipeline.py", "--dry-run", "--json", *refresh),
        ("run", "publish", "shipped", "pipeline.py", "--dry-run", "--json", *refresh),
    )
    same(project, commands=commands)


@pytest.mark.parametrize(
    "refresh",
    [
        ("--refresh=cleaned[retailer=r22]",),
        ("--refresh=cleaned[retailer=r00],cleaned[retailer=r22]",),
        ("--refresh=scored[retailer=r11]",),
        ("--refresh=cleaned[retailer=r22]", "--no-cascade"),
        ("--refresh=cleaned[retailer=r22],named[name=n8]",),
        ("--refresh=cleaned[retailer=r22],scored",),
    ],
)
@pytest.mark.parametrize(
    "change", ["warm", "edited", "missing", "missing_downstream", "changed_key", "empty"]
)
def test_coordinate_refresh_uses_windows_with_the_same_complete_report(project, refresh, change):
    same_refresh_reports(project, refresh, change)


@pytest.mark.parametrize(
    "selector",
    [
        "cleaned[retailer=missing]",
        "cleaned[other=r22]",
        "cleaned[retailer=r22],cleaned[retailer=missing]",
    ],
)
def test_coordinate_refresh_errors_match_the_complete_domain(project, selector):
    envelopes = []
    for window in ("0", "1", "7"):
        proc = barca(
            project,
            "get",
            "pipeline.py",
            "--dry-run",
            "--json",
            f"--refresh={selector}",
            env=clean_env(BARCA_TEST_PREDICT_WINDOW=window, BARCA_TRACE_TIMING="1"),
        )
        assert proc.returncode == 2, proc.stdout + proc.stderr
        assert "windows stopped" not in proc.stderr
        envelopes.append(
            [json.loads(line) for line in proc.stderr.splitlines() if line.startswith("{")]
        )
    assert envelopes[0] and envelopes[0] == envelopes[1] == envelopes[2]


@pytest.mark.parametrize("refresh", [(), ("--refresh-all",), ("--refresh=cleaned[retailer=r22]",)])
@pytest.mark.parametrize("change", ["warm", "values", "keys", "missing"])
def test_polled_sources_are_predicted_in_windows_with_the_same_report(project, refresh, change):
    from .test_dry_run_poll_sensors import files_under

    # Content observations are deterministic across separate dry-run commands.
    edit(project, 'return True, state()["versions"]', 'return state()["versions"]')
    edit(project, 'return True, state()["names"]', 'return state()["names"]')
    if change == "values":
        write(project, versions={**STATE["versions"], "r00": 2})
    elif change == "keys":
        write(
            project,
            versions={
                key: value for key, value in {**STATE["versions"], "new": 1}.items() if key != "r03"
            },
        )
    elif change == "missing":
        assert lose(project, "scored", 3) > 0
    before = files_under(project / ".barca")
    commands = (
        ("get", "pipeline.py", "--dry-run", "--poll-sensors", "--json", *refresh),
        (
            "run",
            "publish",
            "shipped",
            "pipeline.py",
            "--dry-run",
            "--poll-sensors",
            "--json",
            *refresh,
        ),
    )
    same(project, commands)
    assert files_under(project / ".barca") == before


def test_failed_polled_source_preserves_the_same_prediction_and_records_nothing(project):
    from .test_dry_run_poll_sensors import files_under

    edit(project, 'return True, state()["versions"]', 'raise RuntimeError("source down")')
    edit(project, 'return True, state()["names"]', 'return state()["names"]')
    before = files_under(project / ".barca")
    args = ("get", "pipeline.py", "--dry-run", "--poll-sensors", "--refresh-all", "--json")
    held, _ = read(project, args, "2", "0", code=1)
    found, windows = read(project, args, "2", "2", code=1)
    assert windows > 0
    assert found == held
    assert files_under(project / ".barca") == before


@pytest.mark.parametrize("different_domain", [False, True])
def test_manual_output_evidence_survives_windows_for_aligned_and_whole_readers(
    tmp_path, different_domain
):
    source = tmp_path / "pipeline.py"
    source.write_text("""
from barca import Manual, asset, collect, partitions

@asset(partitions={"key": partitions(["a", "b", "c", "d", "e"])}, freshness=Manual)
def manual(key: str) -> str:
    return key + "-original"

@asset(partitions={"key": partitions(["a", "b", "c", "d", "e"])}, inputs={"value": manual})
def aligned(key: str, value: str) -> str:
    return str(value) + key

@asset(inputs={"values": collect(manual)})
def total(values: list) -> str:
    return str(values)
""")
    if different_domain:
        edit(
            tmp_path,
            'partitions(["a", "b", "c", "d", "e"])}, inputs=',
            'partitions(["e", "c", "a", "other"])}, inputs=',
        )
    commands = (
        ("status", "pipeline.py", "--json"),
        ("get", "pipeline.py", "--dry-run", "--json"),
        ("get", "pipeline.py", "--dry-run", "--refresh-all", "--json"),
    )
    same(tmp_path, commands)
    get(tmp_path, "pipeline.py")
    same(tmp_path, commands)
    edit(tmp_path, 'key + "-original"', 'key + "-changed"')
    same(tmp_path, commands)
    get(tmp_path, "pipeline.py", "--refresh-all")
    same(tmp_path, commands)
    assert lose(tmp_path, "manual", 2) > 0
    same(tmp_path, commands)
    replacement = tmp_path / "replacement.json"
    replacement.write_text('"pinned-output"')
    result = barca(tmp_path, "pin", "manual[key=a]", "--from-file", str(replacement), "--json")
    assert result.returncode == 0, result.stderr
    same(tmp_path, commands)


@pytest.mark.parametrize("different_domain", [False, True])
def test_cutoff_output_tokens_and_unknown_readers_match_by_window(tmp_path, different_domain):
    source = tmp_path / "pipeline.py"
    source.write_text("""
from barca import asset, collect, partitions

@asset(partitions={"key": partitions(["a", "b", "c", "d", "e"])}, cutoff=True)
def boundary(key: str) -> str:
    return key + "-original"

@asset(partitions={"key": partitions(["a", "b", "c", "d", "e"])}, inputs={"value": boundary})
def aligned(key: str, value: str) -> str:
    return str(value) + key

@asset(inputs={"values": collect(boundary)})
def total(values: list) -> str:
    return str(values)
""")
    if different_domain:
        edit(
            tmp_path,
            'partitions(["a", "b", "c", "d", "e"])}, inputs=',
            'partitions(["e", "c", "a", "other"])}, inputs=',
        )
    commands = (
        ("status", "pipeline.py", "--json"),
        ("get", "pipeline.py", "--dry-run", "--json"),
        ("get", "pipeline.py", "--dry-run", "--refresh-all", "--json"),
        ("get", "pipeline.py", "--dry-run", "--refresh=boundary[key=a]", "--json"),
    )
    same(tmp_path, commands)
    get(tmp_path, "pipeline.py")
    same(tmp_path, commands)
    edit(tmp_path, 'key + "-original"', 'key + "-changed"')
    same(tmp_path, commands)
    get(tmp_path, "pipeline.py")
    same(tmp_path, commands)
    assert lose(tmp_path, "boundary", 2) > 0
    same(tmp_path, commands)
