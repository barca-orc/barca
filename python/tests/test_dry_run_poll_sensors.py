"""`--dry-run --poll-sensors` evaluates the sensors and records nothing (#1160).

A plain dry run assumes each sensor's last recorded value, so below a sensor it cannot say
whether an asset is up to date. With `--poll-sensors` the sensors' functions run, the
prediction decides with what they returned, and the metadata database, the artifacts and
everything else under `.barca` are left as they were: a real `get` afterwards behaves as if
the dry run had not happened.
"""

import hashlib
import json
import sqlite3
import subprocess
from pathlib import Path

import pytest

from .helpers import barca, clean_env, write_module

PIPELINE = """
    import json
    from pathlib import Path
    from barca import asset, partitions_from, sensor, task

    HERE = Path(__file__).parent


    @sensor()
    def etag() -> str:
        return (HERE / "etag.txt").read_text().strip()


    @sensor()
    def versions() -> dict:
        return json.loads((HERE / "versions.json").read_text())


    @asset(cutoff=True, inputs={"etag": etag})
    def bronze(etag: str) -> dict:
        return {"etag": etag}


    @asset(inputs={"bronze": bronze})
    def silver(bronze: dict) -> dict:
        return {"n": 1, **bronze}


    @asset(partitions={"k": partitions_from(versions)})
    def per_key(k: str) -> str:
        return k


    @asset()
    def other() -> int:
        return 1


    @task(inputs={"silver": silver})
    def publish(silver: dict) -> int:
        return silver["n"]
"""


@pytest.fixture()
def project(tmp_path) -> Path:
    write_module(tmp_path, "pipeline.py", PIPELINE)
    (tmp_path / "etag.txt").write_text("v1\n")
    (tmp_path / "versions.json").write_text(json.dumps({"a": 1, "b": 1}))
    return tmp_path


def result_of(proc: subprocess.CompletedProcess, code: int = 0) -> dict:
    assert proc.returncode == code, (proc.returncode, proc.stderr)
    return json.loads(proc.stdout.strip().splitlines()[-1])


def poll(project: Path, *args: str, code: int = 0) -> dict:
    return result_of(barca(project, *args, "--dry-run", "--poll-sensors", "--json"), code)


def by_name(result: dict) -> dict:
    return {s["id"].split(":")[-1]: s for s in result["steps"]}


def sensors(result: dict) -> dict:
    return {s["id"].split(":")[-1]: s for s in result["sensors"]["nodes"]}


def files_under(root: Path) -> dict:
    """Every file under `root`, by relative path: the SHA-256 of its bytes."""
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def rows(db: Path) -> dict:
    """Every row of every table of the metadata database."""
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        tables = [
            name
            for (name,) in con.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
            )
        ]
        return {t: sorted(map(repr, con.execute(f'SELECT * FROM "{t}"'))) for t in tables}
    finally:
        con.close()


def ran(result: dict) -> dict:
    """What a real run computed: the ids that ran, with the keys of a partitioned one."""
    out = {}
    for step in result["steps"]:
        name = step["id"].split(":")[-1]
        keys = step.get("partitions")
        if keys is not None:
            if keys["will_run"]:
                out[name] = sorted(keys["will_run_keys"])
        elif step["status"] == "ran":
            out[name] = None
    return out


def would_run(result: dict) -> dict:
    """The same, as a dry run predicts it."""
    out = {}
    for step in result["steps"]:
        name = step["id"].split(":")[-1]
        keys = step.get("partitions")
        if keys is not None:
            if keys["will_run"]:
                out[name] = sorted(keys["will_run_keys"])
        elif step["action"] == "run":
            out[name] = None
    return out


def test_an_unchanged_sensor_is_up_to_date_and_nothing_is_recorded(project):
    result_of(barca(project, "get", "pipeline.py", "--json"))
    files = files_under(project / ".barca")
    table_rows = rows(project / ".barca" / "metadata.db")

    result = poll(project, "get", "pipeline.py")

    assert result["up_to_date"] is True
    assert result["sensors"]["values"] == "evaluated"
    assert (result["sensors"]["evaluated"], result["sensors"]["changed"]) == (2, 0)
    assert result["sensors"]["failed"] == 0 and result["sensors"]["seconds"] > 0
    for sensor in sensors(result).values():
        assert sensor["value"] == "evaluated" and sensor["changed"] is False
        assert sensor["observed_at"] and sensor["seconds"] >= 0
    steps = by_name(result)
    assert steps["bronze"]["action"] == "cached"
    assert "was evaluated: the same value as its last run" in steps["bronze"]["detail"]
    assert steps["per_key"]["partitions"]["will_run"] == 0
    assert steps["etag"]["action"] == "run", "a sensor always runs in a real get"
    # Byte for byte and row for row: the database, every artifact, every other file.
    assert files_under(project / ".barca") == files
    assert rows(project / ".barca" / "metadata.db") == table_rows


def test_a_changed_sensor_lists_exactly_what_a_real_get_then_runs(project):
    result_of(barca(project, "get", "pipeline.py", "--json"))
    (project / "etag.txt").write_text("v2\n")
    (project / "versions.json").write_text(json.dumps({"a": 1, "b": 2, "c": 1}))
    files = files_under(project / ".barca")
    table_rows = rows(project / ".barca" / "metadata.db")

    assumed = result_of(barca(project, "get", "pipeline.py", "--dry-run", "--json"))
    predicted = poll(project, "get", "pipeline.py")

    # Without the flag the recorded values are assumed, and the answer is wrong.
    assert assumed["up_to_date"] is True and assumed["sensors"]["values"] == "recorded"
    assert all(s["value"] == "recorded" for s in assumed["sensors"]["nodes"])
    assert "assumes sensor 'etag'" in by_name(assumed)["bronze"]["detail"]

    assert predicted["up_to_date"] is False
    assert predicted["sensors"]["changed"] == 2
    assert would_run(predicted) == {
        "etag": None,
        "versions": None,
        "bronze": None,
        "per_key": ["k=b", "k=c"],
    }
    assert "its value changed since its last run" in by_name(predicted)["bronze"]["detail"]
    assert by_name(predicted)["other"]["action"] == "cached"
    # Neither dry run recorded the new values: the real get still finds them changed.
    assert files_under(project / ".barca") == files
    assert rows(project / ".barca" / "metadata.db") == table_rows
    real = result_of(barca(project, "get", "pipeline.py", "--json"))
    assert by_name(predicted)["silver"]["reason"] == "cutoff_pending"
    assert ran(real) == would_run(predicted) | {"silver": None}
    assert poll(project, "get", "pipeline.py")["up_to_date"] is True


def test_a_fresh_project_gets_no_barca_directory(project):
    result = poll(project, "get", "silver", "pipeline.py")

    assert result["target"] == "silver" and result["up_to_date"] is False
    assert sensors(result) == {
        "etag": {
            "id": "pipeline.py:etag",
            "value": "evaluated",
            "changed": True,
            "seconds": sensors(result)["etag"]["seconds"],
        }
    }
    assert by_name(result)["bronze"]["action"] == "run"
    assert not (project / ".barca").exists()


def test_each_target_says_whether_it_is_up_to_date(project):
    result_of(barca(project, "get", "pipeline.py", "--json"))
    (project / "etag.txt").write_text("v2\n")

    result = poll(project, "get", "silver,per_key,other", "pipeline.py")

    assert result["up_to_date"] is False
    assert {name: t["up_to_date"] for name, t in result["targets"].items()} == {
        "silver": False,
        "per_key": True,
        "other": True,
    }


def test_a_task_is_never_up_to_date(project):
    result_of(barca(project, "run", "publish", "pipeline.py", "--json"))

    result = poll(project, "run", "publish", "pipeline.py")

    assert by_name(result)["silver"]["action"] == "cached"
    assert by_name(result)["publish"]["reason"] == "task"
    assert result["up_to_date"] is False and result["sensors"]["changed"] == 0


FAILING = """
    import time
    from pathlib import Path
    from barca import asset, sensor


    @sensor()
    def feed() -> str:
        if Path(__file__).with_name("down").exists():
            raise RuntimeError("feed down")
        return "ok"


    @sensor(timeout_seconds=1)
    def slow() -> str:
        if Path(__file__).with_name("stuck").exists():
            time.sleep(60)
        return "ok"


    @asset(inputs={"f": feed})
    def below(f: str) -> str:
        return f


    @asset(inputs={"b": below})
    def further(b: str) -> str:
        return b


    @asset(inputs={"s": slow})
    def beside(s: str) -> str:
        return s
"""


def test_a_failing_sensor_is_reported_with_what_could_not_be_decided(tmp_path):
    write_module(tmp_path, "pipeline.py", FAILING)
    result_of(barca(tmp_path, "get", "pipeline.py", "--json"))
    (tmp_path / "down").write_text("")
    files = files_under(tmp_path / ".barca")

    proc = barca(tmp_path, "get", "pipeline.py", "--dry-run", "--poll-sensors", "--json")
    result = result_of(proc, code=1)

    assert result["up_to_date"] is False
    assert (result["sensors"]["evaluated"], result["sensors"]["failed"]) == (1, 1)
    feed = sensors(result)["feed"]
    assert feed["value"] == "failed" and feed["error"].startswith("RuntimeError: feed down")
    assert "changed" not in feed
    steps = by_name(result)
    assert (steps["below"]["action"], steps["below"]["reason"]) == ("unknown", "sensor_failed")
    assert (steps["further"]["action"], steps["further"]["reason"]) == ("unknown", "sensor_failed")
    # The sensor that answered still decides what reads it.
    assert steps["beside"]["action"] == "cached"
    envelope = next(json.loads(x) for x in proc.stderr.splitlines() if x.startswith("{"))
    assert (envelope["kind"], envelope["code"], envelope["node"]) == (
        "step_failed",
        1,
        "pipeline.py:feed",
    )
    assert files_under(tmp_path / ".barca") == files, "a failed sensor is not recorded either"


def test_a_sensor_over_its_timeout_fails_the_dry_run(tmp_path):
    write_module(tmp_path, "pipeline.py", FAILING)
    result_of(barca(tmp_path, "get", "pipeline.py", "--json"))
    (tmp_path / "stuck").write_text("")

    result = poll(tmp_path, "get", "beside", "pipeline.py", code=1)

    slow = sensors(result)["slow"]
    assert slow["value"] == "failed" and "exceeded timeout of 1s" in slow["error"]
    assert by_name(result)["beside"]["reason"] == "sensor_failed"


SIGNALS = """
    from pathlib import Path
    from barca import asset, sensor


    @sensor()
    def flag():
        return Path(__file__).with_name("changed").exists()


    @asset(inputs={"f": flag})
    def reader(f) -> int:
        return 1
"""


def test_an_explicit_change_signal_is_predicted_as_a_run_would_decide(tmp_path):
    write_module(tmp_path, "pipeline.py", SIGNALS)
    result_of(barca(tmp_path, "get", "pipeline.py", "--json"))

    unchanged = poll(tmp_path, "get", "pipeline.py")
    assert sensors(unchanged)["flag"]["changed"] is False and unchanged["up_to_date"] is True

    (tmp_path / "changed").write_text("")
    changed = poll(tmp_path, "get", "pipeline.py")
    assert sensors(changed)["flag"]["changed"] is True
    assert by_name(changed)["reader"]["action"] == "run"
    real = result_of(barca(tmp_path, "get", "pipeline.py", "--json"))
    assert ran(real) == would_run(changed)


def test_the_text_output_says_the_sensors_were_evaluated(project):
    result_of(barca(project, "get", "pipeline.py", "--json"))

    assumed = barca(project, "get", "pipeline.py", "--dry-run", "--pretty")
    polled = barca(project, "get", "pipeline.py", "--dry-run", "--poll-sensors", "--pretty")

    assert "(nothing executed, nothing written)" in assumed.stdout
    assert (
        "2 sensors not evaluated: their last recorded values are assumed "
        "(--poll-sensors evaluates them)" in assumed.stdout
    )
    assert "(sensors evaluated, nothing else executed, nothing written)" in polled.stdout
    assert "2 of 2 sensors evaluated in" in polled.stdout
    assert "(nothing recorded): 0 changed" in polled.stdout


def test_poll_sensors_needs_dry_run_and_this_machine(project):
    alone = barca(project, "get", "pipeline.py", "--poll-sensors", "--json")
    assert alone.returncode == 2 and "--dry-run" in alone.stderr

    served = barca(
        project,
        "get",
        "pipeline.py",
        "--dry-run",
        "--poll-sensors",
        "--server",
        "http://127.0.0.1:9",
        "--json",
    )
    assert served.returncode == 2
    envelope = json.loads(served.stderr.strip().splitlines()[-1])
    assert envelope["kind"] == "usage" and "--poll-sensors" in envelope["error"]
    assert "observed_at" in envelope["remediation"]


@pytest.mark.parametrize("refresh", [["--refresh-all"], ["--refresh", "below"]])
def test_refresh_cannot_make_readers_of_a_failed_evaluated_sensor_runnable(tmp_path, refresh):
    write_module(tmp_path, "pipeline.py", FAILING)
    result_of(barca(tmp_path, "get", "pipeline.py", "--json"))
    (tmp_path / "down").touch()
    before = files_under(tmp_path / ".barca")
    result = poll(tmp_path, "get", "pipeline.py", *refresh, code=1)
    steps = by_name(result)
    for name in ("below", "further"):
        assert (steps[name]["action"], steps[name]["reason"]) == ("unknown", "sensor_failed")
    assert files_under(tmp_path / ".barca") == before


def test_a_task_waits_on_a_failed_evaluated_sensor_even_when_forced(tmp_path):
    source = FAILING.replace(
        "from barca import asset, sensor", "from barca import asset, sensor, task"
    )
    source = source.replace('@asset(inputs={"b": below})', '@task(inputs={"b": below})')
    write_module(tmp_path, "pipeline.py", source)
    result_of(barca(tmp_path, "run", "further", "pipeline.py", "--json"))
    (tmp_path / "down").touch()
    before = files_under(tmp_path / ".barca")
    result = poll(tmp_path, "run", "further", "pipeline.py", "--refresh-all", code=1)
    for name in ("below", "further"):
        step = by_name(result)[name]
        assert (step["action"], step["reason"]) == ("unknown", "sensor_failed")
    assert files_under(tmp_path / ".barca") == before


@pytest.mark.parametrize("keys", [["a", "a", "b"], ["a]", "b"]])
def test_polled_source_is_evaluated_once_for_repeated_and_opaque_keys(tmp_path, keys):
    from .test_predict_windows import scrub

    write_module(
        tmp_path,
        "pipeline.py",
        r"""
        from pathlib import Path
        from barca import asset, partitions_from, sensor

        @sensor()
        def source():
            with Path("calls").open("a") as out:
                out.write("source\n")
            return KEYS

        @asset(partitions={"k": partitions_from(source)})
        def value(k: str) -> str:
            return k
    """.replace("KEYS", repr(keys)),
    )
    documents = []
    for window in ("0", "1"):
        (tmp_path / "calls").unlink(missing_ok=True)
        proc = barca(
            tmp_path,
            "get",
            "pipeline.py",
            "--dry-run",
            "--poll-sensors",
            "--json",
            env=clean_env(BARCA_TEST_PREDICT_WINDOW=window, BARCA_TRACE_TIMING="1"),
        )
        documents.append(scrub(result_of(proc)))
        assert (tmp_path / "calls").read_text().splitlines() == ["source"]
        assert not (tmp_path / ".barca").exists()
        if window != "0":
            assert "windows stopped" not in proc.stderr
    assert documents[0] == documents[1]
