"""Start-up overhead (#560), checked by counting rather than by timing.

Workers used to start one at a time: the coordinator started one, waited 30-40 ms for it to
connect, and only then started the next. A wave of work now starts every worker it can use at
once and takes each connection as it arrives. A warm run (every step cached) used to open the
metadata DB eleven times; it opens it once to start, once per phase, and once to record.

What a worker imports before its first step is counted too (#1253): `dataclasses` (which
imports `inspect`, `ast`, `dis` and `tokenize`) from 0.39.6 and `concurrent.futures` (which
imports `logging` and `traceback`) from 0.48.0 made every worker's start 60% more work, 10 ms
of a 47 ms one-asset run, and nothing measured it.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

from .helpers import barca


def traced(project: Path, *args: str, **env: str) -> str:
    proc = barca(project, *args, env={**os.environ, "BARCA_TRACE_TIMING": "1", **env})
    assert proc.returncode == 0, proc.stderr
    return proc.stderr


def worker_lines(trace: str) -> list[tuple[str, int]]:
    """("spawned" | "connected", worker id) in the order the trace printed them."""
    return [
        (m.group(2), int(m.group(1)))
        for m in re.finditer(r"worker (\d+) (?:process )?(spawned|connected)", trace)
    ]


def test_a_wave_of_workers_starts_before_any_is_waited_for(tmp_path):
    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset\n"
        + "".join(f"\n@asset()\ndef a{i}() -> int:\n    return {i}\n" for i in range(4))
    )
    # A negligible pull cost makes every step a batch of its own: four batches, four workers.
    trace = traced(
        tmp_path,
        "get",
        "pipeline.py",
        "--json",
        BARCA_POOL_SIZE="4",
        BARCA_COMM_COST_SECONDS="1e-9",
    )
    lines = worker_lines(trace)
    spawned = [w for kind, w in lines if kind == "spawned"]
    # Not every worker need connect: the first ones can finish all four steps before the last
    # has started, and the run then stops it.
    assert sorted(spawned) == [0, 1, 2, 3], trace
    # The count of serial waits: a worker started only after another one connected. Started
    # one at a time, it was three.
    first_connect = next(i for i, (kind, _) in enumerate(lines) if kind == "connected")
    serial_waits = sum(1 for kind, _ in lines[first_connect:] if kind == "spawned")
    assert serial_waits == 0, trace
    assert "starting 4 worker(s)" in trace


def test_a_one_step_run_starts_one_worker(tmp_path):
    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset\n\n@asset()\ndef only() -> int:\n    return 1\n"
    )
    trace = traced(tmp_path, "get", "pipeline.py", "--json", BARCA_POOL_SIZE="8")
    assert [kind for kind, _ in worker_lines(trace)] == ["spawned", "connected"], trace


def test_a_warm_run_starts_no_worker_and_bounds_metadata_connections(tmp_path):
    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset\n\n"
        "@asset()\ndef a() -> int:\n    return 1\n\n"
        "@asset(inputs={'a': a})\ndef b(a: int) -> int:\n    return a + 1\n\n"
        "@asset(inputs={'b': b})\ndef c(b: int) -> int:\n    return b + 1\n"
    )
    traced(tmp_path, "get", "pipeline.py", "--json")
    warm = traced(tmp_path, "get", "pipeline.py", "--json")
    assert worker_lines(warm) == [], warm
    phases = len(re.findall(r"phase\d+_cache_check_done", warm))
    opens = int(re.search(r"metadata db opens (\d+)", warm).group(1))
    # One connection for the whole run (#1056, A8), opened once: the format is checked
    # read-only before the writer is opened, because SQLite must not checkpoint an
    # unsupported DB. Before, every visit opened both: 2 * (phases + 2).
    assert phases >= 1
    assert opens == 2, warm


# The standard-library modules a worker imports to start, by top-level name, on Python 3.12 to
# 3.14 (the versions differ in what `pathlib`, `shutil` and `socket` import). Importing one
# more costs every worker of every run: before adding a name here, import it where it is used
# (in the function, as `_sinks.serve_publish` does `concurrent.futures`), or measure what it
# adds (`python -X importtime -c "import barca._worker"`) and say so in the change.
WORKER_STARTUP_MODULES = {
    "array", "bisect", "bz2", "collections", "compression", "contextlib", "copy", "copyreg",
    "enum", "errno", "fcntl", "fnmatch", "functools", "glob", "grp", "hashlib", "importlib",
    "io", "ipaddress", "itertools", "json", "keyword", "lzma", "math", "ntpath", "operator",
    "pathlib", "pickle", "platform", "pwd", "random", "re", "reprlib", "select", "selectors",
    "shlex", "shutil", "signal", "socket", "struct", "tempfile", "threading", "types",
    "typing", "urllib", "uuid", "warnings", "weakref", "zlib",
}  # fmt: skip


def test_a_worker_imports_no_module_that_is_not_listed():
    # orjson is optional (the `fast` extra) and imports `dataclasses` itself: without it the
    # list is the same in every environment.
    code = (
        "import sys\n"
        "sys.modules['orjson'] = None\n"
        "before = set(sys.modules)\n"
        "import barca._worker\n"
        "print('\\n'.join(sorted(set(sys.modules) - before)))\n"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    names = {name.split(".")[0] for name in done.stdout.split() if not name.startswith("_")}
    imported = names - {"barca", "orjson"}
    # The interpreter imports some of the list itself before the worker does, so it is a
    # limit, not what must be found.
    assert imported <= WORKER_STARTUP_MODULES, (
        f"a worker now imports {sorted(imported - WORKER_STARTUP_MODULES)} to start: "
        "see WORKER_STARTUP_MODULES"
    )
    # What the two regressions imported, by name, whatever the interpreter had loaded.
    loaded = set(done.stdout.split())
    for heavy in ("dataclasses", "inspect", "ast", "concurrent.futures", "logging", "traceback"):
        assert heavy not in loaded, f"a worker imports {heavy} to start"
