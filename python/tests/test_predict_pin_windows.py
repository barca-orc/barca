"""Pinned materializations and pruned inputs keep complete prediction reports by window."""

import json

import pytest

from .helpers import barca, clean_env
from .test_predict_selection_windows import write_pipeline
from .test_predict_windows import edit, get, lose, same


def pin(root, name):
    replacement = root / "replacement.json"
    replacement.write_text('"fixed"')
    result = barca(root, "pin", name, "--from-file", str(replacement), "--json")
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


@pytest.mark.parametrize("kind", ["literal", "list", "dict"])
@pytest.mark.parametrize("pinned", ["first", "second", "all_second"])
@pytest.mark.parametrize("selected", [False, True])
@pytest.mark.parametrize("change", ["warm", "edited", "refresh", "no_cascade", "refresh_all"])
def test_pins_use_windows_with_identical_selection_pruning_and_reports(
    tmp_path, kind, pinned, selected, change
):
    write_pipeline(tmp_path, kind)
    get(tmp_path, "pipeline.py")
    if pinned == "all_second":
        for a in ["z", "a", "m"]:
            for b in ["1", "2"]:
                pin(tmp_path, f"second[a={a},b={b}]")
    else:
        pin(tmp_path, f"{pinned}[a=a,b=1]")
    if change == "edited":
        edit(tmp_path, "return a + b", 'return a + b + "changed"')
    refresh = ("--refresh=first[a=z]",) if change in ("refresh", "no_cascade") else ()
    if change == "refresh_all":
        refresh = ("--refresh-all",)
    if change == "no_cascade":
        refresh += ("--no-cascade",)
    selection = ("--partition", '[{"a":"a","b":"1"},{"a":"z","b":"2"}]') if selected else ()
    same(
        tmp_path,
        (
            ("status", "pipeline.py", "--json"),
            ("get", "second", "pipeline.py", "--dry-run", "--json", *selection, *refresh),
            ("run", "publish", "pipeline.py", "--dry-run", "--json", *selection, *refresh),
        ),
        # A refreshed source has no future output to expand; neither predictor invents keys.
        windowed=not (change == "refresh_all" and kind != "literal"),
    )


@pytest.mark.parametrize("kind", ["literal", "list"])
def test_missing_pinned_output_is_an_error_after_its_window_was_released(tmp_path, kind):
    write_pipeline(tmp_path, kind)
    get(tmp_path, "pipeline.py")
    result = pin(tmp_path, "first[a=a,b=1]")
    from pathlib import Path

    artifact = Path(result["version"]["artifact"])
    if not artifact.is_absolute():
        artifact = tmp_path / artifact
    artifact.unlink()
    edit(tmp_path, 'return value + "!"', 'return value + "changed"')
    envelopes = []
    for window in ["0", "1", "2", "4096"]:
        proc = barca(
            tmp_path,
            "get",
            "second",
            "pipeline.py",
            "--dry-run",
            "--json",
            env=clean_env(BARCA_TEST_PREDICT_WINDOW=window, BARCA_TRACE_TIMING="1"),
        )
        assert proc.returncode == 2, proc.stdout + proc.stderr
        assert "windows stopped" not in proc.stderr, proc.stderr
        envelopes.append(
            [json.loads(line) for line in proc.stderr.splitlines() if line.startswith("{")]
        )
    assert envelopes[0] and all(envelope == envelopes[0] for envelope in envelopes)


@pytest.mark.parametrize("kind", ["literal", "list", "dict"])
def test_pins_prune_missing_upstream_artifacts_without_changing_recovery(tmp_path, kind):
    write_pipeline(tmp_path, kind)
    get(tmp_path, "pipeline.py")
    pin(tmp_path, "second[a=a,b=1]")
    assert lose(tmp_path, "first", 2)
    edit(tmp_path, 'return value + "!"', 'return value + "changed"')
    same(tmp_path, (("get", "second", "pipeline.py", "--dry-run", "--json"),))


@pytest.mark.parametrize("remove_pinned", [False, True])
def test_polled_membership_keeps_only_current_keys_while_pruning_pins(tmp_path, remove_pinned):
    write_pipeline(tmp_path, "list")
    source = tmp_path / "pipeline.py"
    source.write_text(
        source.read_text()
        .replace(
            "from barca import asset,",
            "from barca import sensor, asset,",
        )
        .replace("@asset\ndef left", "@sensor\ndef left")
    )
    get(tmp_path, "pipeline.py")
    pin(tmp_path, "second[a=a,b=1]")
    edit(
        tmp_path,
        "return ['z', 'a', 'm']",
        "return ['q', 'z']" if remove_pinned else "return ['q', 'a', 'z']",
    )
    same(tmp_path, (("get", "second", "pipeline.py", "--dry-run", "--json", "--poll-sensors"),))


def test_an_unpartitioned_pin_does_not_force_other_domains_to_be_held(tmp_path):
    write_pipeline(tmp_path, "list")
    with (tmp_path / "pipeline.py").open("a") as source:
        source.write("\n@asset\ndef unrelated(): return 'ordinary'\n")
    get(tmp_path, "pipeline.py")
    pin(tmp_path, "unrelated")
    edit(tmp_path, "return a + b", 'return a + b + "changed"')
    same(
        tmp_path,
        (
            ("status", "pipeline.py", "--json"),
            ("get", "second", "pipeline.py", "--dry-run", "--json"),
        ),
    )


@pytest.mark.parametrize("kind", ["literal", "list", "dict"])
def test_refresh_of_a_key_removed_by_pin_pruning_preserves_the_usage_error(tmp_path, kind):
    write_pipeline(tmp_path, kind)
    get(tmp_path, "pipeline.py")
    pin(tmp_path, "second[a=a,b=1]")
    envelopes = []
    for window in ["0", "1", "7", "4096"]:
        proc = barca(
            tmp_path,
            "get",
            "second",
            "pipeline.py",
            "--dry-run",
            "--json",
            "--partition",
            '[{"a":"a","b":"1"},{"a":"z","b":"2"}]',
            "--refresh=first[a=a]",
            env=clean_env(BARCA_TEST_PREDICT_WINDOW=window, BARCA_TRACE_TIMING="1"),
        )
        assert proc.returncode == 2, proc.stdout + proc.stderr
        assert "windows stopped" not in proc.stderr
        envelopes.append(
            [json.loads(line) for line in proc.stderr.splitlines() if line.startswith("{")]
        )
    assert envelopes[0] and all(envelope == envelopes[0] for envelope in envelopes)


@pytest.mark.parametrize("kind", ["literal", "list", "dict"])
@pytest.mark.parametrize("pinned", ["first", "second", "all_second"])
def test_a_fan_in_hashes_every_retained_pin_and_recovers_only_needed_inputs(tmp_path, kind, pinned):
    write_pipeline(tmp_path, kind)
    get(tmp_path, "pipeline.py")
    keys = (
        [(a, b) for a in ["z", "a", "m"] for b in ["1", "2"]]
        if pinned == "all_second"
        else [("a", "1")]
    )
    for a, b in keys:
        pin(tmp_path, f"{('second' if pinned == 'all_second' else pinned)}[a={a},b={b}]")
    edit(tmp_path, "return a + b", 'return a + b + "changed"')
    same(tmp_path, (("get", "total", "pipeline.py", "--dry-run", "--json"),))


def test_repeated_inherited_memberships_preserve_pin_hashes_in_a_fan_in(tmp_path):
    from .test_predict_duplicate_windows import PIPELINE

    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    get(tmp_path, "total", "pipeline.py")
    pin(tmp_path, "second[k=z]")
    edit(tmp_path, "return k * 2", "return k * 3")
    same(
        tmp_path,
        (
            ("get", "total", "pipeline.py", "--dry-run", "--json"),
            ("status", "pipeline.py", "--json"),
        ),
    )


@pytest.mark.parametrize("kind", ["list", "dict"])
def test_unavailable_memberships_name_the_first_missing_dimension_consistently(tmp_path, kind):
    write_pipeline(tmp_path, kind)
    get(tmp_path, "pipeline.py")
    pin(tmp_path, "second[a=a,b=1]")
    for window in ["0", "1", "2", "4096"]:
        proc = barca(
            tmp_path,
            "get",
            "second",
            "pipeline.py",
            "--dry-run",
            "--json",
            "--refresh-all",
            env=clean_env(BARCA_TEST_PREDICT_WINDOW=window),
        )
        assert proc.returncode == 0, proc.stderr
        unknown = [step for step in json.loads(proc.stdout)["steps"] if step["action"] == "unknown"]
        assert unknown
        assert all("output of 'left'" in step["detail"] for step in unknown)
