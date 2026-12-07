"""Linux coordinator RSS with one worker paused inside its first batched call.

BARCA_BIN=/path/to/barca python benchmarks/incremental_dag/held_items.py
"""

import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time


PIPELINE = """from pathlib import Path
import time
from barca import asset, partitions

@asset(partitions={"k": partitions([str(k) for k in range(8192)])}, batch=16)
def leaf(k: list[str]):
    if not Path("release").exists():
        Path("waiting").touch()
        while not Path("release").exists():
            time.sleep(0.005)
    return dict.fromkeys(k, 1)
"""


def measure(binary, project, window):
    (project / "barca.toml").touch()
    (project / "pipeline.py").write_text(PIPELINE)
    trace = project / "trace.log"
    env = dict(
        os.environ, BARCA_TRACE_TIMING="1", BARCA_POOL_SIZE="1", BARCA_TEST_LOAD_WINDOW=str(window)
    )
    for name in ("BARCA_SERVER", "BARCA_REMOTE_URI", "BARCA_ENV", "BARCA_OUTPUT"):
        env.pop(name, None)
    with trace.open("w") as log, (project / "result.json").open("w") as out:
        process = subprocess.Popen(
            [binary, "get", "leaf", "pipeline.py", "--json"],
            cwd=project,
            stderr=log,
            stdout=out,
            env=env,
        )
        try:
            deadline = time.monotonic() + 60
            while not (project / "waiting").exists():
                if process.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(
                        f"worker did not reach first call: {trace.read_text()[-2000:]}"
                    )
                time.sleep(0.005)
            time.sleep(0.05)
            held = re.findall(r"worker wait with (\d+) held items", trace.read_text())
            if not held:
                raise RuntimeError("coordinator did not report its held item count")
            fields = {}
            for line in Path(f"/proc/{process.pid}/smaps_rollup").read_text().splitlines():
                name, _, value = line.partition(":")
                if name in ("Rss", "Anonymous"):
                    fields[name] = int(value.split()[0])
            (project / "release").touch()
            if process.wait(timeout=120):
                raise RuntimeError(trace.read_text()[-2000:])
        finally:
            (project / "release").touch()
            if process.poll() is None:
                process.kill()
                process.wait()
    assert json.loads((project / "result.json").read_text())["steps_executed"] == 8192
    return dict(
        window=window, held=int(held[-1]), rss_kib=fields["Rss"], anonymous_kib=fields["Anonymous"]
    )


if __name__ == "__main__":
    binary = str(Path(os.environ["BARCA_BIN"]).resolve())
    for window in (64, 1024, 256, 4096, 4096, 256, 1024, 64, 256, 64, 4096, 1024):
        with tempfile.TemporaryDirectory(prefix="barca-held-items-") as directory:
            print(json.dumps(measure(binary, Path(directory), window)), flush=True)
