"""Generate a chain of pipeline files for the cross-file load benchmark (issues #1346, #1376).

`python generate.py <dir> [files] [layout]` writes `files` pipeline files. Each defines one
asset; the asset of file i takes its input from the asset of file i-1, which it imports.
Default: 500 files. `layout` is where the files are:

- `flat` (default): all in one directory, `stage_NNNN.py`.
- `packages`: one per directory, `job_NNNN/pipeline.py` beside an `__init__.py`.
- `dirs`: one per directory, `job_NNNN/pipeline.py` with no `__init__.py`.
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
    layout = sys.argv[3] if len(sys.argv) > 3 else "flat"
    if layout not in ("flat", "packages", "dirs"):
        sys.exit(f"unknown layout {layout!r}: flat, packages or dirs")
    root.mkdir(parents=True, exist_ok=True)
    (root / "barca.toml").write_text("")
    for i in range(files):
        source = NEXT.format(i=i, p=i - 1) if i else FIRST
        if layout == "flat":
            (root / f"stage_{i:04d}.py").write_text(source)
            continue
        directory = root / f"job_{i:04d}"
        directory.mkdir(exist_ok=True)
        if layout == "packages":
            (directory / "__init__.py").write_text("")
        source = source.replace(
            f"from stage_{i - 1:04d} import", f"from job_{i - 1:04d}.pipeline import"
        )
        (directory / "pipeline.py").write_text(source)


if __name__ == "__main__":
    main()
