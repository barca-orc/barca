"""Trusted single-host deployment and publication from an asset version."""

import contextlib
import copy
import json
import subprocess
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import pytest
from barca import deploy

from .helpers import barca, clean_env, free_port, wait_until
from .served import Serve

PIPELINE = """
from barca import asset, sink, task
from helper import value

@asset()
def source():
    return value()

@asset(inputs={"n":source})
def report(n):
    return n + 1

@task(inputs={"n":report})
def never(n):
    with open("task-ran", "w") as output:
        output.write(str(n))

sink("local.json", asset=report)
sink("served.json", asset=report, server_only=True)
"""


@pytest.fixture
def project(tmp_path):
    repo, store = tmp_path / "repo", tmp_path / "store"
    repo.mkdir()
    (repo / "pipeline.py").write_text(PIPELINE)
    (repo / "helper.py").write_text("def value(): return 5\n")
    base = deploy.promote(
        store, deploy.build(repo, deploy.current(store), []), "release", "initial"
    )
    return repo, store, base


def test_two_promotions_one_parent_and_recovery(project, tmp_path):
    repo, store, base = project
    candidates = []
    for n in [10, 20]:
        (repo / "helper.py").write_text(f"def value(): return {n}\n")
        candidates.append(deploy.build(repo, base, ["report"]))

    def submit(bundle):
        try:
            return deploy.promote(store, bundle, "patch", "incident-123")
        except ValueError as error:
            assert "stale parent" in str(error)
            return None

    with ThreadPoolExecutor(2) as pool:
        answers = list(pool.map(submit, candidates))
    assert answers.count(None) == 1
    winner = answers.index(None) ^ 1
    head = deploy.current(store)
    assert head["number"] == 2 and head["baseline"] == 1
    assert head["digest"] == candidates[winner]["digest"] != base["digest"]
    assert submit(candidates[winner]) == head
    assert not (store / head["directory"] / "served.json").exists()
    checkout = tmp_path / "checkout"
    assert deploy.pull(store, checkout) == head
    assert (checkout / "helper.py").read_text() == candidates[winner]["manifest"]["files"][
        "helper.py"
    ]
    replacement = deploy.promote(store, deploy.build(checkout, head, []), "release", "reviewed")
    assert replacement["baseline"] == replacement["number"] == 3
    assert replacement["digest"] == head["digest"] and replacement["kind"] == "release"


def test_reject_inconsistent_candidate_and_reused_request(project):
    repo, store, base = project
    candidate = deploy.build(repo, base, ["report"])
    wrong = copy.deepcopy(candidate)
    wrong["parent"]["digest"] = "inconsistent"
    with pytest.raises(ValueError, match="stale parent"):
        deploy.promote(store, wrong, "patch", "race")
    wrong = copy.deepcopy(candidate)
    wrong["manifest"]["files"]["helper.py"] += "\n"
    with pytest.raises(ValueError, match="digest"):
        deploy.promote(store, wrong, "patch", "tampered")
    wrong = copy.deepcopy(candidate)
    wrong["results"]["report"]["value"] = -1
    with pytest.raises(ValueError, match="inputs changed"):
        deploy.promote(store, wrong, "patch", "wrong value")
    assert deploy.current(store) == base
    deploy.promote(store, candidate, "patch", "incident")
    with pytest.raises(ValueError, match="request ID"):
        deploy.promote(store, candidate, "patch", "different")


def test_activation_preserves_pins_and_rejects_removal(project):
    repo, store, base = project
    root = store / base["directory"]
    assert barca(root, "get", "report", "--sinks", "declared").returncode == 0
    published = (root / "local.json").read_bytes()
    (root / "override.json").write_text("10")
    pin = barca(root, "pin", "source", "--from-file", "override.json", "--json")
    assert pin.returncode == 0, pin.stderr
    (repo / "helper.py").write_text("def value(): return 20\n")
    head = deploy.promote(store, deploy.build(repo, base, []), "release", "update")
    assert (store / head["directory"] / "local.json").read_bytes() == published
    result = barca(store / head["directory"], "get", "report", "-o", "value")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == 11
    (repo / "pipeline.py").write_text("from barca import asset\n@asset()\ndef new(): return 0\n")
    with pytest.raises(ValueError, match="pinned asset"):
        deploy.promote(store, deploy.build(repo, head, []), "release", "remove")
    assert deploy.current(store) == head


def _ready(url):
    try:
        with urllib.request.urlopen(url + "/health", timeout=1) as response:
            return response.status == 200
    except OSError:
        return False


def test_versioned_server_owns_lock_refuses_legacy_writers_and_refreshes(project):
    repo, store, base = project
    port = free_port()
    root = store / base["directory"]
    url = f"http://127.0.0.1:{port}"

    proc = subprocess.Popen(
        [sys.executable, "-m", "barca.deploy", "serve", str(store), "--port", str(port)],
        env=clean_env(),
    )
    try:
        wait_until(lambda: _ready(url), proc=proc)
        with pytest.raises(ValueError, match="Drain"):
            deploy.promote(store, deploy.build(repo, base, []), "patch", "while running")
        for route in ["/dynamic", "/ledger/runs", "/ledger/refresh"]:
            with pytest.raises(urllib.error.HTTPError) as err:
                urllib.request.urlopen(
                    urllib.request.Request(
                        url + route, data=b"{}", headers={"Content-Type": "application/json"}
                    ),
                    timeout=5,
                )
            assert err.value.code == 403
        wait_until((root / "served.json").exists, "automatic publication", timeout=85, proc=proc)
        assert json.loads((root / "served.json").read_text()) == 6
        assert not (root / "task-ran").exists()
        (repo / "helper.py").write_text("def value(): return 41\n")
        candidate = deploy.build(repo, base, ["report"])
        receipt = deploy.promote(store, candidate, "patch", "hotfix", restart=True)
        wait_until(lambda: _ready(url), proc=proc)
        result = barca(repo, "get", "report", "--server", url, "-o", "value")
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == 42
        active = store / receipt["directory"]
        assert (active / "served.json").read_text() == "42"
        (active / "helper.py").write_text("def value(): return 99\n")
        drift = barca(repo, "get", "report", "--server", url, "-o", "value")
        assert drift.returncode != 0
        assert "activated snapshot" in drift.stderr + drift.stdout
        (active / "helper.py").write_bytes((repo / "helper.py").read_bytes())
        restored = barca(repo, "get", "report", "--server", url, "-o", "value")
        assert restored.returncode == 0, restored.stderr
        assert json.loads(restored.stdout) == 42
    finally:
        proc.terminate()
        proc.wait(timeout=30)


def test_python_local_get_requires_explicit_publication(project, monkeypatch):
    import barca as api

    repo, _, _ = project
    monkeypatch.chdir(repo)
    with pytest.raises(TypeError, match="asset"):
        api.sink("local.json")
    assert api.get("report", server=False) == 6
    assert not (repo / "local.json").exists()
    assert api.get("report", server=False, sinks="declared") == 6
    assert json.loads((repo / "local.json").read_text()) == 6
    assert not (repo / "served.json").exists()


def test_new_and_conditional_sink_publish_without_recomputing(project):
    repo, _, _ = project
    first = barca(repo, "get", "report", "--json")
    assert first.returncode == 0, first.stderr
    assert not (repo / "local.json").exists() and not (repo / "served.json").exists()
    assert json.loads(first.stdout)["sinks_mode"]["mode"] == "off"
    (repo / "pipeline.py").write_text(PIPELINE + '\nsink("more.json", asset=report)\n')
    second = barca(repo, "get", "report", "--json", "--sinks", "declared")
    assert json.loads(second.stdout)["steps_executed"] == 0
    assert (repo / "more.json").read_text() == "6"
    assert (repo / "local.json").exists() and not (repo / "served.json").exists()
    (repo / "helper.py").write_text("def value(): return 2+3\n")
    changed = barca(repo, "get", "report", "--json")
    assert json.loads(changed.stdout)["steps_executed"] == 1
    with Serve(repo, "--no-schedule") as server:
        result = barca(repo, "get", "report", "--server", server.url, "--json")
        assert result.returncode == 0, result.stderr
        assert (repo / "served.json").read_text() == "6"


def test_remote_parent_local_step_and_verified_publication(project, tmp_path):
    repo, store, base = project
    out = tmp_path / "out"
    with Serve(store / base["directory"], "--no-schedule") as server:
        bundle = deploy.build(
            repo, base, ["report"], server=server.url, inputs=["source"], publish_local=out
        )
    assert bundle["results"]["report"]["value"] == 6
    assert list(out.rglob("local.json"))
    receipt = deploy.promote(store, bundle, "patch", "handoff")
    root = store / receipt["directory"]
    with Serve(root, "--no-schedule") as server:
        report = barca(repo, "get", "report", "--server", server.url, "--json")
        assert report.returncode == 0, report.stderr
        assert json.loads(report.stdout)["steps_executed"] == 0
        assert (root / "served.json").read_text() == "6"


def test_remote_pull_patch_retry_and_conflict(project, tmp_path, monkeypatch):
    """Exercise both CLIs and the remote shell, substituting only SSH transport."""
    import os

    _, store, base = project
    remote = tmp_path / "remote store"
    store.rename(remote)
    ssh = tmp_path / "ssh"
    ssh.write_text(
        "#!/bin/sh\nset -eu\n"
        'test "$1 $2 $3 $4 $5" = "-T -o BatchMode=yes -- operator"\n'
        'test "$#" = 6\n'
        'exec /bin/sh -c "$6"\n'
    )
    ssh.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])

    def call(action, *args, success=True):
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "barca.deploy",
                action,
                str(remote),
                "--host",
                "operator",
                "--host-python",
                sys.executable,
                *args,
            ],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=60,
        )
        if success:
            assert proc.returncode == 0, proc.stderr
            return json.loads(proc.stdout)
        assert proc.returncode != 0
        return proc.stderr

    checkout = tmp_path / "checkout"
    assert call("pull", str(checkout)) == base
    (checkout / "helper.py").write_text("def value(): return 12\n")
    first = deploy.build(checkout, base, ["report"])
    other = deploy.build(checkout, base, ["report"])
    bundle = tmp_path / "candidate.json"
    bundle.write_text(json.dumps(first))
    reason = "operator's fix $(echo example)"
    receipt = call("patch", str(bundle), "--reason", reason)
    assert receipt["reason"] == reason and receipt["number"] == base["number"] + 1
    assert receipt["results"]["report"] == deploy._digest(13)
    assert call("patch", str(bundle), "--reason", reason) == receipt
    bundle.write_text(json.dumps(other))
    assert "stale parent" in call("patch", str(bundle), "--reason", reason, success=False)
    assert call("current") == receipt
    assert call("pull", "updated") == receipt
    assert (tmp_path / "updated/helper.py").read_text() == "def value(): return 12\n"


def test_active_source_drift_blocks_pull_and_promotion(project, tmp_path):
    repo, store, head = project
    candidate = deploy.build(repo, head, ["report"])
    (store / head["directory"] / "helper.py").write_text("def value(): return 99\n")
    with pytest.raises(ValueError, match="differ from the activated snapshot"):
        deploy.pull(store, tmp_path / "checkout")
    with pytest.raises(ValueError, match="differ from the activated snapshot"):
        deploy.promote(store, candidate, "patch", "drift")
    assert deploy.current(store) == head
    assert not (tmp_path / "checkout").exists()


def test_candidate_cannot_change_configuration_during_replay(project, monkeypatch):
    repo, store, head = project
    candidate = deploy.build(repo, head, ["report"])
    verify = deploy._verify_results

    def change_config(work, bundle):
        verify(work, bundle)
        (work / "barca.toml").write_text("# edited during replay\n")

    monkeypatch.setattr(deploy, "_verify_results", change_config)
    with pytest.raises(ValueError, match="source or configuration"):
        deploy.promote(store, candidate, "patch", "drift")
    assert deploy.current(store) == head


def test_ordinary_server_graph_versions_survive_restart(project):
    repo, _, _ = project
    with Serve(repo, "--no-schedule") as server:
        first = server.get("/project/version")
        assert first == server.get("/project/version")
        (repo / "helper.py").write_text("def value(): return 5 + 0\n")
        second = server.get("/project/version")
        assert second["number"] == first["number"] + 1
        assert second["digest"] != first["digest"]
    with Serve(repo, "--no-schedule") as server:
        assert second == server.get("/project/version")
        (repo / "helper.py").write_text("def value(): return 5\n")
        reverted = server.get("/project/version")
        assert reverted["number"] == second["number"] + 1
        assert reverted["digest"] == first["digest"]


@contextlib.contextmanager
def _managed_host(store, root):
    port = free_port()
    url = f"http://127.0.0.1:{port}"
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "barca.deploy",
            "serve",
            str(store),
            "--port",
            str(port),
            "--no-schedule",
        ],
        env=clean_env(),
    )
    try:
        wait_until((root / ".barca/serve.sock").exists, "operator socket", proc=proc)
        wait_until(lambda: _ready(url), "HTTP listener", proc=proc)
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=30)


def test_publish_local_computation_on_managed_host_without_patching(project, tmp_path, monkeypatch):
    repo, store, head = project
    root = store / head["directory"]
    with _managed_host(store, root) as url:
        pipeline = repo / "pipeline.py"
        pipeline.write_text(PIPELINE.replace("return n + 1", "return n + 4"))
        bundle = deploy.build(repo, head, ["report"], server=url, inputs=["source"])
        with pytest.raises(ValueError, match="stale parent"):
            deploy.publish(store, {**bundle, "parent": {}})
        assert not (root / "served.json").exists()
        # The deployed server must reconcile a previously published cache hit too.
        prior = barca(repo, "get", "report", "--server", url, "-o", "value")
        assert json.loads(prior.stdout) == 6
        versions = bundle["imports"]["source"]["versions"]
        previous = versions["pipeline.py:source"]
        versions["pipeline.py:source"] = "stale"
        with pytest.raises(ValueError, match="upstream input changed"):
            deploy.publish(store, bundle)
        versions["pipeline.py:source"] = previous
        held = barca(repo, "pause", "sink=served.json", "--server", url)
        assert held.returncode == 0, held.stderr
        with pytest.raises(ValueError, match="paused"):
            deploy.publish(store, bundle)
        resumed = barca(repo, "resume", "sink=served.json", "--server", url)
        assert resumed.returncode == 0, resumed.stderr
        # Execute the SSH sender and host command with local transport. The
        # host receives result data, never the edited pipeline or helpers.
        import os

        ssh = tmp_path / "ssh"
        ssh.write_text('#!/bin/sh\nexec /bin/sh -c "$6"\n')
        ssh.chmod(0o700)
        monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
        path = tmp_path / "result.json"
        path.write_text(json.dumps(bundle))
        sent = subprocess.run(
            [
                sys.executable,
                "-m",
                "barca.deploy",
                "publish",
                str(store),
                str(path),
                "--host",
                "operator",
                "--host-python",
                sys.executable,
            ],
            capture_output=True,
            text=True,
            timeout=45,
            cwd=tmp_path,
        )
        assert sent.returncode == 0, sent.stderr
        receipt = json.loads(sent.stdout)
        assert receipt["results"] == [{"node_id": "pipeline.py:report", "published": 2}]
        assert json.loads((root / "served.json").read_text()) == 9
        assert deploy.current(store) == head
        assert (root / "pipeline.py").read_text() == PIPELINE
        report = barca(repo, "get", "report", "--server", url, "-o", "value")
        assert json.loads(report.stdout) == 6
        assert json.loads((root / "served.json").read_text()) == 6


def test_publish_selected_keys_and_typed_artifacts(project):
    import base64

    import pandas as pd

    repo, store, base = project
    pipeline = repo / "pipeline.py"
    pipeline.write_text("""
import pandas as pd
from barca import asset, partitions, sink

@asset(partitions={"region": partitions(["eu", "uk"])})
def report(region):
    return {"name": region}

@asset(partitions={"region": partitions(["eu", "uk"])})
def sales(region) -> pd.DataFrame:
    return pd.DataFrame({"market": [region], "amount": [12]})

@asset(serializer="csv")
def summary() -> pd.DataFrame:
    return pd.DataFrame({"total": [24]})

@asset(partitions={"region": partitions(["eu west", "eu_west"])})
def ambiguous(region):
    return region

@asset(serializer="pickle")
def pair():
    return (1, 2)

sink("report.json", asset=report, server_only=True)
sink("sales/", asset=sales, server_only=True)
sink("sales.parquet", asset=sales)
sink("summary.csv", asset=summary)
sink("pair.pkl", asset=pair)
sink("ambiguous.json", asset=ambiguous)
""")
    head = deploy.promote(store, deploy.build(repo, base, []), "release", "tables")
    root = store / head["directory"]
    bundle = deploy.build(repo, head, ["report", "sales", "summary", "pair"])
    with _managed_host(store, root):
        collisions = deploy.build(repo, head, ["ambiguous"])
        with pytest.raises(ValueError, match="conflicting file destination"):
            deploy.publish(store, collisions)
        assert not list(root.glob("ambiguous*.json"))
        for problem in ("duplicate", "unknown", "digest"):
            bad = copy.deepcopy(bundle)
            result = bad["results"]["report"]
            items = result["artifacts"]
            if problem == "duplicate":
                items.append(items[0])
            elif problem == "unknown":
                items[1]["key"] = "region=missing"
                result["inputs_and_definitions"]["pipeline.py:report[region=missing]"] = "hash"
            else:
                items[1]["data"] = "e30="
            result["content"] = deploy._digest(items)
            with pytest.raises(
                ValueError, match="duplicate deployment key|artifact digest mismatch"
            ):
                deploy.publish(store, bad)
            assert not list(root.glob("report*.json"))
        answers = deploy.publish(store, bundle)["results"]
        assert [r["published"] for r in answers] == [2, 4, 1, 1]
        for target, filename in [("summary", "summary.csv"), ("pair", "pair.pkl")]:
            artifact = bundle["results"][target]["artifacts"][0]
            assert (root / filename).read_bytes() == base64.b64decode(artifact["data"])
        for region in ("eu", "uk"):
            file = root / f"sales/region={region}/part-0.parquet"
            assert pd.read_parquet(file).to_dict("list") == {"market": [region], "amount": [12]}
        pipeline.write_text(
            pipeline.read_text().replace('"name": region', '"name": region.upper()')
        )
        selected = deploy.build(repo, head, ["report"], partition="region=eu")
        assert deploy.publish(store, selected)["results"][0]["published"] == 1
        assert sorted(json.loads(f.read_text())["name"] for f in root.glob("report*.json")) == [
            "EU",
            "uk",
        ]
        assert deploy.current(store) == head
    # Replay must use the same partition selection when a reviewed patch follows.
    assert deploy.promote(store, selected, "patch", "selected")["number"] == head["number"] + 1


def test_handed_off_pickle_is_never_loaded(tmp_path, monkeypatch):
    from barca import _sinks

    monkeypatch.setattr(_sinks, "_cached_value", lambda _: pytest.fail("loaded pickle"))
    item = {
        "node_id": "pipeline.py:report",
        "path": str(tmp_path / "input.pkl"),
        "format": "pickle",
        "copy_only": True,
        "sinks": [{"path": str(tmp_path / "out.json")}],
    }
    answer = _sinks.republish({"items": [item]})
    assert "only be copied" in answer["items"][0]["sinks"][0]["error"]
    assert not (tmp_path / "out.json").exists()


def test_partitioned_server_inputs_through_cache_publication_and_replay(project):
    repo, store, base = project
    pipeline = repo / "pipeline.py"
    pipeline.write_text("""
import pandas as pd
from barca import asset, partitions, sink

@asset(partitions={"region": partitions(["eu","uk"])})
def sales(region) -> pd.DataFrame:
    return pd.DataFrame({"amount": [5 if region == "eu" else 8]})

@asset(serializer="csv")
def rates() -> pd.DataFrame:
    return pd.DataFrame({"factor": [2]})

@asset(partitions={"region": partitions(["eu","uk"])}, inputs={"rows":sales, "factors": rates})
def report(region, rows: pd.DataFrame, factors: pd.DataFrame):
    return {"region":region,"total": int(rows.amount.sum() * factors.factor.sum())}

sink("totals.json", asset=report, server_only=True)
""")
    head = deploy.promote(store, deploy.build(repo, base, []), "release", "tables")
    root = store / head["directory"]
    with _managed_host(store, root) as url:

        def build(selection=None):
            return deploy.build(
                repo, head, ["report"], server=url, inputs=["sales", "rates"], partition=selection
            )

        first = build()
        cached = build()
        assert first["imports"] == cached["imports"]
        assert len(first["imports"]["sales"]["versions"]) == 2
        assert deploy.publish(store, cached)["results"][0]["published"] == 2
        assert sorted(json.loads(f.read_text())["total"] for f in root.glob("totals*.json")) == [
            10,
            16,
        ]
        selected = build("region=eu")
        assert list(selected["imports"]["sales"]["versions"]) == ["pipeline.py:sales[region=eu]"]
        stale = copy.deepcopy(selected)
        stale["imports"]["sales"]["versions"]["pipeline.py:sales[region=eu]"] = "stale"
        with pytest.raises(ValueError, match="upstream input changed"):
            deploy.publish(store, stale)
        assert deploy.publish(store, selected)["results"][0]["published"] == 1
        assert not deploy._run(root, "pin")["pins"]
    assert deploy.promote(store, selected, "patch", "verified")["number"] == head["number"] + 1


def test_pickle_input_requires_trusted_server(project):
    repo, store, base = project
    (repo / "pipeline.py").write_text("""
from barca import asset
@asset(serializer="pickle")
def pair():
    return (3,4)

@asset(inputs={"values":pair})
def total(values):
    return sum(values)
""")
    head = deploy.promote(store, deploy.build(repo, base, []), "release", "pair")
    with Serve(store / head["directory"], "--no-schedule") as server:
        with pytest.raises(ValueError, match="--trust-pickle"):
            deploy.build(repo, head, ["total"], server=server.url, inputs=["pair"])
        bundle = deploy.build(
            repo, head, ["total"], server=server.url, inputs=["pair"], trust_pickle=True
        )
        assert bundle["results"]["total"]["value"] == 7


def test_runtime_keys_import_their_source_before_replay(project):
    repo, store, base = project
    (repo / "pipeline.py").write_text("""
from barca import asset, partitions_from
@asset()
def regions():
    return ["eu", "uk"]

@asset(partitions={"region": partitions_from(regions)})
def raw(region):
    return {"name": region}

@asset(partitions={"region": partitions_from(raw)})
def report(region, raw):
    return raw["name"] + region
""")
    head = deploy.promote(store, deploy.build(repo, base, []), "release", "regions")
    with Serve(store / head["directory"], "--no-schedule") as server:
        bundle = deploy.build(repo, head, ["report"], server=server.url, inputs=["raw"])
    assert set(bundle["imports"]) == {"regions", "raw"}
    wire = json.loads(deploy._encode(bundle))
    assert deploy.promote(store, wire, "patch", "runtime")["number"] == head["number"] + 1
