"""Generate a chain of pipeline files for the cross-file load benchmark (issue #1346).

`python generate.py <dir> [files]` writes `files` pipeline files in one directory. Each defines
one asset; the asset of file i takes its input from the asset of file i-1, which it imports.
Default: 500 files.
"""

import sys
from pathlib import Path

FIRST = """from barca import asset


@asset()
def step_0000() -> int:
    return 0
"""

NEXT = """from barca import asset
from stage_{p:04d} import step_{p:04d}


@asset(inputs={{"prev": step_{p:04d}}})
def step_{i:04d}(prev: int) -> int:
    return prev + 1
"""


def main() -> None:
    root = Path(sys.argv[1])
    files = int(sys.argv[2]) if len(sys.argv) > 2 else 500
    root.mkdir(parents=True, exist_ok=True)
    (root / "barca.toml").write_text("")
    (root / "stage_0000.py").write_text(FIRST)
    for i in range(1, files):
        (root / f"stage_{i:04d}.py").write_text(NEXT.format(i=i, p=i - 1))


if __name__ == "__main__":
    main()
