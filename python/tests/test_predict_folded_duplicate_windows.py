"""Repeated display IDs retain the last folded token, including repeated window positions."""

import pytest

from .test_predict_windows import get, same


@pytest.mark.parametrize("policy", ["freshness=Manual", "cutoff=True"])
def test_duplicate_positions_keep_output_evidence_until_the_window_is_released(tmp_path, policy):
    (tmp_path / "pipeline.py").write_text(f"""
from barca import Manual, asset, collect, partitions

@asset(partitions={{"key": partitions(["z", "a", "z", "b"])}}, {policy})
def feed(key: str) -> str:
    return key

@asset(inputs={{"values": collect(feed)}})
def total(values: list) -> str:
    return str(values)
""")
    get(tmp_path, "pipeline.py")
    same(
        tmp_path,
        (
            ("status", "pipeline.py", "--json"),
            ("get", "pipeline.py", "--dry-run", "--json"),
        ),
    )
