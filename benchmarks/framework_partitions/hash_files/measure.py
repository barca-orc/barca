"""Linux PSS of a fresh local hash-and-write run. See ../README.md for setup."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

import psutil

HERE = Path(__file__).resolve().parent


def sample(root):
    parent = children = 0
    try:
        processes = [root, *root.children(recursive=True)]
    except psutil.NoSuchProcess:
        return 0, 0
    for process in processes:
        try:
            with Path(f"/proc/{process.pid}/smaps_rollup").open() as stream:
                pss = next(int(line.split()[1]) for line in stream if line.startswith("Pss:"))
        except (FileNotFoundError, ProcessLookupError, StopIteration):
            continue
        if process.pid == root.pid:
            parent = pss
        else:
            children += pss
    return parent, children


def measure(framework, count, project):
    results = project / "results"
    results.mkdir(parents=True)
    env = dict(
        os.environ,
        KEYS=str(count),
        RESULTS=str(results),
        PYTHONPATH=str(HERE),
        BARCA_POOL_SIZE="16",
        DAGSTER_HOME=str(project),
        PREFECT_HOME=str(project),
        PREFECT_LOGGING_LEVEL="ERROR",
        PREFECT_SERVER_ANALYTICS_ENABLED="false",
        PREFECT_TASKS_REFRESH_CACHE="true",
    )
    python = Path(env[f"{framework.upper()}_PYTHON"])
    env.update(
        PATH=str(python.parent) + os.pathsep + env["PATH"], VIRTUAL_ENV=str(python.parent.parent)
    )
    if framework == "barca":
        command = [os.environ["BARCA_BIN"], "get", HERE / "pipeline.py", "--refresh-all"]
    else:
        command = [python, HERE / f"{framework}_run.py"]
    parent_at_peak = children_at_peak = 0
    with (project / "run.log").open("w") as log:
        start = time.monotonic()
        with subprocess.Popen(command, cwd=project, env=env, stdout=log, stderr=log) as process:
            root = psutil.Process(process.pid)
            while process.poll() is None:
                parent, children = sample(root)
                if parent + children > parent_at_peak + children_at_peak:
                    parent_at_peak, children_at_peak = parent, children
                time.sleep(0.025)
        elapsed = time.monotonic() - start
        if process.returncode:
            raise RuntimeError(f"{framework} failed, see {log.name}")
    assert len(list(results.iterdir())) == count
    for i in range(count):
        key = f"k{i:04d}"
        assert (results / key).read_text() == hashlib.sha256(key.encode()).hexdigest()
    return dict(
        framework=framework,
        keys=count,
        seconds=round(elapsed, 4),
        tree_peak_pss_kib=parent_at_peak + children_at_peak,
        parent_at_peak_kib=parent_at_peak,
        children_at_peak_kib=children_at_peak,
    )


if __name__ == "__main__":
    root_dir = Path(os.environ["PROJECTS_DIR"]).resolve()
    for count in map(int, os.environ.get("KEYS", "50,500,5000").split(",")):
        for framework in ("barca", "dagster", "prefect"):
            print(
                json.dumps(measure(framework, count, root_dir / f"{framework}-{count}")), flush=True
            )
