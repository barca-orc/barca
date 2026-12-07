"""Sensor change explanations preserve parsed display-ID behavior across windows."""

import pytest

from .test_predict_windows import edit, get, same


@pytest.mark.parametrize("opaque", ["x]", "]", "nul\x00key"])
def test_opaque_sensor_keys_keep_sensor_change_labels_in_indexed_explanations(tmp_path, opaque):
    (tmp_path / "pipeline.py").write_text("""
from barca import asset, partitions, sensor

@sensor(partitions={"key": partitions(["x]", "x", "a"])})
def feed(key: str) -> str:
    return key

@asset(partitions={"key": partitions(["x]", "x", "a"])}, inputs={"value": feed})
def aligned(key: str, value: str) -> str:
    return value + key
""")
    path = tmp_path / "pipeline.py"
    path.write_text(path.read_text().replace('["x]", "x", "a"]', repr([opaque, "x", "a"])))
    get(tmp_path, "pipeline.py")
    same(
        tmp_path,
        (
            ("status", "pipeline.py", "--json"),
            ("get", "pipeline.py", "--dry-run", "--json"),
        ),
    )
    edit(tmp_path, "return key", 'return key + "-edited"')
    same(
        tmp_path,
        (
            ("status", "pipeline.py", "--json"),
            ("get", "pipeline.py", "--dry-run", "--json"),
        ),
    )
