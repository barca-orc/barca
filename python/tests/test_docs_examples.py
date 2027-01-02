"""The built-in manual (`barca docs`) must stay accurate.

Every Python example in a topic parses, every pipeline-shaped example is discovered by
`barca list`, and the runnable examples execute and produce what the text claims. If you change
CLI flags, decorators or output behavior, update crates/barca-cli/docs/ and these tests fail
until the manual matches again.
"""

import ast
import json
import re
import subprocess
from pathlib import Path

import pytest
from barca.api import _find_binary

from .get_values import value_args

FENCE = re.compile(r"^```(\w*)\n(.*?)^```", re.S | re.M)


def blocks(body: str, lang: str) -> list[str]:
    return [m.group(2) for m in FENCE.finditer(body) if m.group(1) == lang]


def is_pipeline(code: str) -> bool:
    return "from barca import" in code and any(d in code for d in ("@asset", "@task", "@sensor"))


@pytest.fixture(scope="module")
def binary() -> str:
    return _find_binary()


@pytest.fixture(scope="module")
def topics(binary) -> dict[str, str]:
    out = subprocess.run(
        [binary, "docs", "--all", "--json"], capture_output=True, text=True, check=True
    )
    return {t["name"]: t["content"] for t in json.loads(out.stdout)["topics"]}


def barca(binary: str, cwd: Path, *args: str) -> subprocess.CompletedProcess:
    # `get` prints artifact paths by default; the examples check values, so read them with
    # `-o value` unless a test asks for the pointer itself (`-o path --json`).
    return subprocess.run([binary, *value_args(args)], cwd=cwd, capture_output=True, text=True)


def result(proc: subprocess.CompletedProcess) -> dict:
    assert proc.returncode == 0, f"exit {proc.returncode}\nstderr:\n{proc.stderr}"
    out = proc.stdout.strip()
    try:
        return json.loads(out)  # pretty-printed (plan, list, docs, history, stats)
    except json.JSONDecodeError:
        return json.loads(out.splitlines()[-1])  # get/run: user prints may precede the JSON line


def write_example(topics: dict[str, str], name: str, cwd: Path) -> Path:
    code = blocks(topics[name], "python")[0]
    path = cwd / "pipeline.py"
    path.write_text(code)
    return path


# ─── Structure ────────────────────────────────────────────────────────────────


def test_every_python_block_parses(topics):
    for name, body in topics.items():
        for i, code in enumerate(blocks(body, "python")):
            try:
                ast.parse(code)
            except SyntaxError as e:
                pytest.fail(f"docs topic '{name}', python block {i}: {e}")


FILE_MARKER = "# file: "


def project_files(code: str) -> str | None:
    """A block that starts with `# file: <path>` is one file of a multi-file example."""
    first = code.lstrip().splitlines()[0] if code.strip() else ""
    return first[len(FILE_MARKER) :].strip() if first.startswith(FILE_MARKER) else None


def test_every_pipeline_example_is_discovered_by_list(binary, topics, tmp_path):
    checked = 0
    for name, body in topics.items():
        for i, code in enumerate(blocks(body, "python")):
            if not is_pipeline(code) or project_files(code):
                continue
            f = tmp_path / f"{name.replace('/', '_')}_{i}.py"
            f.write_text(code)
            proc = barca(binary, tmp_path, "list", str(f), "--json")
            nodes = result(proc)["nodes"]
            assert nodes, f"docs topic '{name}', block {i}: `barca list` found no nodes"
            checked += 1
    assert checked >= 8, "expected the manual to contain many pipeline examples"


def test_multi_file_examples_form_one_project(binary, topics, tmp_path):
    """Blocks marked `# file: <path>` in a topic are written into one project, which plain
    `barca list` (tree discovery) must read as one DAG, with every node in it."""
    checked = 0
    for name, body in topics.items():
        files = [(project_files(c), c) for c in blocks(body, "python") if project_files(c)]
        if not files:
            continue
        root = tmp_path / name.replace("/", "_")
        root.mkdir()
        (root / "barca.toml").write_text("")
        for rel, code in files:
            (root / rel).parent.mkdir(parents=True, exist_ok=True)
            (root / rel).write_text(code)
        nodes = result(barca(binary, root, "list", "--json"))["nodes"]
        ids = {n["id"] for n in nodes}
        for rel, code in files:
            if is_pipeline(code):
                assert any(i.startswith(f"{rel}:") for i in ids), (name, rel, ids)
        checked += 1
    assert checked >= 1, "expected at least one multi-file example (barca docs discovery)"


def write_project(topics: dict[str, str], name: str, root: Path) -> Path:
    """Write a topic's `# file: <path>` blocks into `root` (with a barca.toml)."""
    root.mkdir(parents=True, exist_ok=True)
    (root / "barca.toml").write_text("")
    for code in blocks(topics[name], "python"):
        rel = project_files(code)
        if rel:
            (root / rel).parent.mkdir(parents=True, exist_ok=True)
            (root / rel).write_text(code)
    return root


def test_discovery_topic_cross_file_example_runs(binary, topics, tmp_path):
    root = write_project(topics, "discovery", tmp_path / "proj")
    run = result(barca(binary, root, "run", "validate"))
    assert run["final_output"] == {"status": "PASS"}
    assert run["steps_executed"] == 3
    # "from the root or any directory below it"
    again = result(barca(binary, root / "pipelines", "run", "validate"))
    assert again["steps_executed"] == 1


def test_docs_command_surface(binary, tmp_path):
    index = result(barca(binary, tmp_path, "docs", "--json"))
    names = [t["name"] for t in index["topics"]]
    assert {"overview", "types", "cache", "agents", "examples/duckdb"} <= set(names)
    one = result(barca(binary, tmp_path, "docs", "types", "--json"))
    assert one["name"] == "types" and one["content"].startswith("# ")
    bad = barca(binary, tmp_path, "docs", "typs")
    # The closest topic (#556), then every valid topic.
    assert bad.returncode == 2 and "Did you mean 'types'?" in bad.stderr
    assert all(f"\n  {n}\n" in bad.stderr + "\n" for n in names), bad.stderr
    assert bad.stdout == ""


# ─── Runnable examples ────────────────────────────────────────────────────────


def test_example_duckdb_dag(binary, topics, tmp_path):
    pytest.importorskip("duckdb")
    write_example(topics, "examples/duckdb", tmp_path)
    out = result(barca(binary, tmp_path, "get", "top_region", "pipeline.py"))
    assert out["final_output"] == {"region": "EMEA", "orders": 3, "revenue": 465.5}
    arts = tmp_path / ".barca" / "artifacts"
    for node in ("orders", "customers", "orders_enriched", "revenue_by_region"):
        assert list((arts / f"pipeline.py--{node}").rglob("*.parquet")), f"{node} not parquet"
    assert list((arts / "pipeline.py--top_region").rglob("*.json"))
    # Parquet steps return a pointer on stdout, as the manual says.
    ptr = result(
        barca(binary, tmp_path, "get", "revenue_by_region", "pipeline.py", "-o", "path", "--json")
    )
    assert ptr["final_output"]["_barca_artifact"]["format"] == "parquet"


@pytest.mark.parametrize("pool", [1, 2, 3])
def test_example_partitions(binary, topics, tmp_path, monkeypatch, pool):
    monkeypatch.setenv("BARCA_POOL_SIZE", str(pool))
    write_example(topics, "examples/partitions", tmp_path)
    plan = result(barca(binary, tmp_path, "plan", "pipeline.py"))
    steps = [s for p in plan["phases"] for st in p["streams"] for s in st["steps"]]
    # A physical plan step holds a chunk of keys; execution still covers all three.
    assert steps.count("pipeline.py:sales") == pool
    first = result(barca(binary, tmp_path, "get", "summary", "pipeline.py"))
    assert first["steps_executed"] == 4
    assert first["final_output"] == {"regions": 3, "total": 1200}
    second = result(barca(binary, tmp_path, "get", "summary", "pipeline.py"))
    assert second["steps_executed"] == 0  # every partition and the fan-in come from cache
    # Every key of an asset is in the asset's directory: three files there.
    assert (
        len(list((tmp_path / ".barca" / "artifacts" / "pipeline.py--sales").rglob("*.json"))) == 3
    )

    # "Add "latam" to the list in the decorator ...: 2 steps run, `sales` for `latam` and
    # `summary`" (#283: up to 0.18 this ran all five).
    example = tmp_path / "pipeline.py"
    listed = 'partitions(["emea", "amer", "apac"])'
    assert listed in example.read_text(), "the example lists its keys inside the decorator"
    example.write_text(
        example.read_text().replace(listed, listed.replace('"apac"', '"apac", "latam"'))
    )
    grown = result(barca(binary, tmp_path, "get", "summary", "pipeline.py"))
    assert grown["steps_executed"] == 2
    assert partition_keys_run(grown) == {"pipeline.py:sales": ["region=latam"]}
    assert {s["id"]: s["status"] for s in grown["steps"]}["pipeline.py:summary"] == "ran"
    assert grown["final_output"] == {"regions": 4, "total": 1700}

    # "Remove a region and only `summary` runs."
    example.write_text(example.read_text().replace('"amer", ', ""))
    shrunk = result(barca(binary, tmp_path, "get", "summary", "pipeline.py"))
    assert shrunk["steps_executed"] == 1
    assert partition_keys_run(shrunk) == {}
    assert shrunk["final_output"] == {"regions": 3, "total": 1300}


def partition_keys_run(run: dict) -> dict:
    """Partitioned step id -> the keys that executed in this run (steps with none left out)."""
    return {
        s["id"]: s["partitions"]["will_run_keys"]
        for s in run["steps"]
        if s.get("partitions", {}).get("will_run_keys")
    }


@pytest.mark.parametrize("pool", [1, 2, 3])
def test_partitions_topic_example(binary, topics, tmp_path, monkeypatch, pool):
    """The partitions topic's main example, as written (#189): `partitions_from(sales)` gives
    `margin` the keys of `sales`, and each key receives the key and that key's `sales` output."""
    monkeypatch.setenv("BARCA_POOL_SIZE", str(pool))
    write_example(topics, "partitions", tmp_path)
    plan = result(barca(binary, tmp_path, "plan", "pipeline.py"))
    steps = [s for p in plan["phases"] for st in p["streams"] for s in st["steps"]]
    # Chains are divided into worker-sized chunks, independently of key coverage.
    assert steps.count("pipeline.py:sales") == pool
    assert steps.count("pipeline.py:margin") == pool
    assert steps.count("pipeline.py:summary") == 1

    margin = result(barca(binary, tmp_path, "get", "margin", "pipeline.py"))
    assert margin["steps_executed"] == 6  # three sales keys, then three margin keys
    arts = tmp_path / ".barca" / "artifacts"
    margins = [json.loads(a.read_text()) for a in (arts / "pipeline.py--margin").rglob("*.json")]
    assert sorted(margins, key=lambda m: m["region"]) == [
        {"region": region, "margin": 80.0} for region in ("amer", "apac", "emea")
    ]

    summary = result(barca(binary, tmp_path, "get", "summary", "pipeline.py"))
    assert summary["steps_executed"] == 1  # every partition of sales comes from cache
    assert summary["final_output"] == {"total": 1200}
    assert result(barca(binary, tmp_path, "get", "pipeline.py"))["steps_executed"] == 0

    # "Changing the keys: adding a key runs that key and no other ... a `partitions_from`
    # consumer runs for the new key only, and a `collect` fan-in runs again" (#283).
    example = tmp_path / "pipeline.py"
    listed = 'partitions(["emea", "amer", "apac"])'
    assert listed in example.read_text(), "the example lists its keys inside the decorator"
    example.write_text(
        example.read_text().replace(listed, listed.replace('"apac"', '"apac", "latam"'))
    )
    grown = result(barca(binary, tmp_path, "get", "pipeline.py"))
    assert partition_keys_run(grown) == {
        "pipeline.py:sales": ["region=latam"],
        "pipeline.py:margin": ["region=latam"],
    }
    assert {s["id"]: s["status"] for s in grown["steps"]}["pipeline.py:summary"] == "ran"
    assert grown["steps_executed"] == 3

    # "removing a key or reordering the list runs no key."
    example.write_text(example.read_text().replace('["emea", "amer", ', '["amer", "emea", '))
    assert result(barca(binary, tmp_path, "get", "pipeline.py"))["steps_executed"] == 0
    example.write_text(example.read_text().replace('"amer", ', ""))
    shrunk = result(barca(binary, tmp_path, "get", "pipeline.py"))
    assert partition_keys_run(shrunk) == {}
    assert shrunk["steps_executed"] == 1  # the fan-in


@pytest.mark.parametrize("pool", [1, 3])
def test_partitions_topic_selecting_keys(binary, topics, tmp_path, monkeypatch, pool):
    """The partitions topic, "Selecting keys": a selection narrows `sales` as well as the
    target, skips the fan-in with one note, and a later full run serves the selected key."""
    monkeypatch.setenv("BARCA_POOL_SIZE", str(pool))
    write_example(topics, "partitions", tmp_path)
    apac = result(
        barca(binary, tmp_path, "get", "margin", "pipeline.py", "--partition", "region=apac")
    )
    assert partition_keys_run(apac) == {
        "pipeline.py:sales": ["region=apac"],
        "pipeline.py:margin": ["region=apac"],
    }
    proc = subprocess.run(
        [binary, "get", "pipeline.py", "--partition", "region=emea", "--json"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert (
        "[barca] note: --partition skips a fan-in that reads every key: summary. Run without "
        "--partition to update it."
    ) in proc.stderr.splitlines()
    steps = {s["id"]: s for s in json.loads(proc.stdout.splitlines()[-1])["steps"]}
    assert steps["pipeline.py:summary"]["reason"] == "partition_selection"
    full = result(barca(binary, tmp_path, "get", "margin", "pipeline.py"))
    assert partition_keys_run(full) == {
        "pipeline.py:sales": ["region=amer"],
        "pipeline.py:margin": ["region=amer"],
    }


def test_partitions_topic_keyed_sensor_example(binary, topics, tmp_path):
    """ "Updating only what changed, across many partitions": one query returns every retailer's
    version, and only the retailer whose version changed is computed again."""
    duckdb = pytest.importorskip("duckdb")
    (code,) = [b for b in blocks(topics["partitions"], "python") if "warehouse.duckdb" in b]
    (tmp_path / "pipeline.py").write_text(code)
    db = duckdb.connect(str(tmp_path / "warehouse.duckdb"))
    db.execute("create table orders (retailer varchar, updated_at timestamp)")
    db.execute(
        "insert into orders select 'r' || lpad(i::varchar, 6, '0'), timestamp '2026-10-22 09:00:00'"
        " from range(50) t(i)"
    )
    db.close()

    first = result(barca(binary, tmp_path, "get", "scored", "pipeline.py"))
    assert first["steps_executed"] == 101  # the sensor, 50 keys of cleaned, 50 of scored
    assert first["final_output"]["retailer=r000007"]["as_of"] == "2026-10-22 09:00:00"
    again = result(barca(binary, tmp_path, "get", "scored", "pipeline.py"))
    assert again["steps_executed"] == 1  # "the sensor runs; every key is cached"

    db = duckdb.connect(str(tmp_path / "warehouse.duckdb"))
    db.execute("insert into orders values ('r000007', timestamp '2026-10-22 09:14:03')")
    db.close()
    # The dry run, after the sensor saw the new value, names the key and why.
    assert result(barca(binary, tmp_path, "get", "retailer_versions", "pipeline.py"))
    dry = result(barca(binary, tmp_path, "get", "scored", "pipeline.py", "--dry-run", "--json"))
    cleaned = next(s for s in dry["steps"] if s["id"] == "pipeline.py:cleaned")
    assert cleaned["partitions"]["will_run_keys"] == ["retailer=r000007"]
    assert cleaned["partitions"]["changed"] == {
        "retailer=r000007": ["value pipeline.py:retailer_versions"]
    }
    tick = result(barca(binary, tmp_path, "get", "scored", "pipeline.py"))
    assert tick["steps_executed"] == 3
    assert partition_keys_run(tick) == {
        "pipeline.py:cleaned": ["retailer=r000007"],
        "pipeline.py:scored": ["retailer=r000007"],
    }
    assert tick["final_output"]["retailer=r000007"]["rows"] == 2


def test_partitions_topic_batched_example(binary, topics, tmp_path):
    """The manual's 20-key set-based example rechecks three retailers with unchanged data."""
    code = next(b for b in blocks(topics["partitions"], "python") if "reading orders of" in b)
    (tmp_path / "pipeline.py").write_text(code)
    versions = {f"r{i:02}": "a" for i in range(20)}
    (tmp_path / "versions.json").write_text(json.dumps(versions))
    (tmp_path / "orders.csv").write_text(
        "retailer,amount\n" + "".join(f"r{i:02},{i}\nr{i:02},1\n" for i in range(20))
    )
    first = result(barca(binary, tmp_path, "get", "scored", "pipeline.py"))
    assert first["steps_executed"] == 41
    assert first["final_output"]["retailer=r03"] == [{"retailer": "r03", "total": 4, "n": 2}]
    for key in ("r03", "r11", "r17"):
        versions[key] = "b"
    (tmp_path / "versions.json").write_text(json.dumps(versions))
    result(barca(binary, tmp_path, "get", "retailer_versions", "pipeline.py"))
    dry = result(barca(binary, tmp_path, "get", "scored", "pipeline.py", "--dry-run", "--json"))
    steps = {s["id"]: s for s in dry["steps"]}
    assert steps["pipeline.py:orders"]["batch"] == {"grouping": "batch=all", "keys": 3, "calls": 1}
    assert steps["pipeline.py:scored"]["action"] == "unknown"
    proc = barca(binary, tmp_path, "get", "scored", "pipeline.py")
    tick = result(proc)
    assert tick["steps_executed"] == 4  # sensor and three orders, identical rows keep scored cached
    logs = result(barca(binary, tmp_path, "logs", tick["run_id"], "--json"))
    assert "reading orders of 3 retailers" in [line["line"] for line in logs]

    # A row can change without an update to the producer's version file.
    with (tmp_path / "orders.csv").open("a") as source:
        source.write("r03,7\n")
    changed = result(barca(binary, tmp_path, "get", "scored", "pipeline.py"))
    assert partition_keys_run(changed) == {
        "pipeline.py:orders": ["retailer=r03"],
        "pipeline.py:scored": ["retailer=r03"],
    }
    assert changed["final_output"]["retailer=r03"] == [{"retailer": "r03", "total": 11, "n": 3}]


def site_example(path, marker):
    root = Path(__file__).resolve().parents[2]
    page = root / path if path == "README.md" else root / "site/src/content/docs" / path
    if not page.exists():
        pytest.skip("site docs are not in this checkout")
    return next(b for b in blocks(page.read_text(), "python") if marker in b)


@pytest.mark.parametrize(
    ("page", "marker", "target", "expected"),
    [
        ("README.md", "def orders_csv()", "orders", ["1,10", "2,20"]),
        ("guide.md", "def orders_csv()", "order_count", 2),
        ("examples/sensors.md", "def orders_version()", "total", {"rows": 2, "amount": 30}),
    ],
)
def test_site_csv_assets_use_the_observed_data(binary, tmp_path, page, marker, target, expected):
    code = site_example(page, marker)
    # Replace the file between observation and consumption to detect any second read.
    code = code.replace(
        'return Path("orders.csv").read_text()',
        'text = Path("orders.csv").read_text()\n    Path("orders.csv").unlink()\n    return text',
    )
    (tmp_path / "pipeline.py").write_text(code)
    source = tmp_path / "orders.csv"
    source.write_text("id,amount\n1,10\n2,20\n")
    run = result(barca(binary, tmp_path, "get", target, "pipeline.py"))
    assert not source.exists()
    assert run["final_output"] == expected


def test_site_tasks_share_model_data_and_order_effects(binary, tmp_path):
    code = site_example("examples/tasks.md", "def smoke_test(")
    (tmp_path / "pipeline.py").write_text(code)

    def run(*args):
        return result(barca(binary, tmp_path, "run", "notify", "pipeline.py", "--json", *args))

    first = run()
    assert first["steps_executed"] == 5
    assert run()["steps_executed"] == 3
    refreshed = run("--refresh", "raw_data")
    assert refreshed["steps_executed"] == 4
    assert not refreshed["warnings"]


def test_site_asset_refresh_uses_content_by_default(binary, tmp_path):
    code = site_example("examples/one-asset-one-input.md", "def a()")
    path = tmp_path / "pipeline.py"
    path.write_text(code)

    def get(*args):
        return result(barca(binary, tmp_path, "get", "b", "pipeline.py", *args))

    assert get()["steps_executed"] == 2
    path.write_text(code.replace('"banana"', '"ban" + "ana"'))
    assert get()["steps_executed"] == 1
    for flags in [[], ["--no-cascade"]]:
        run = get("--refresh", "a", *flags)
        assert run["steps_executed"] == 1 and not run["warnings"]
    assert get("--refresh-all")["steps_executed"] == 2


def test_overview_topic_example(binary, topics, tmp_path):
    write_example(topics, "overview", tmp_path)
    nodes = result(barca(binary, tmp_path, "list", "pipeline.py", "--json"))["nodes"]
    assert {n["id"] for n in nodes} == {"pipeline.py:numbers", "pipeline.py:total"}
    first = result(barca(binary, tmp_path, "get", "total", "pipeline.py"))
    assert first["steps_executed"] == 2 and first["final_output"] == {"total": 6}
    assert result(barca(binary, tmp_path, "get", "total", "pipeline.py"))["steps_executed"] == 0


def test_assets_topic_example(binary, topics, tmp_path):
    write_example(topics, "assets", tmp_path)
    clean = result(barca(binary, tmp_path, "get", "clean", "pipeline.py"))
    assert clean["steps_executed"] == 2 and clean["final_output"] == {"x": 2}
    # Manual: never computed, so it is computed only when named in --refresh.
    assert barca(binary, tmp_path, "get", "pinned", "pipeline.py").returncode == 2
    pinned = barca(binary, tmp_path, "get", "pinned", "pipeline.py", "--refresh", "pinned")
    assert result(pinned)["final_output"] == {"x": 0}
    # A Schedule asset still materializes on `barca get`; the schedule fires only under serve.
    assert result(barca(binary, tmp_path, "get", "daily", "pipeline.py"))["final_output"] == {
        "x": 2
    }


def test_assets_topic_accepted_arguments_example(binary, topics, tmp_path):
    """The "Accepted arguments" section: the example is rejected with exactly the two lines
    the manual prints, exit 2, and the table lists what the Python stubs take."""
    import inspect

    import barca as stubs

    body = topics["assets"]
    snippet = next(b for b in blocks(body, "python") if "`input` for `inputs`" in b)
    header = 'from barca import asset\n\n\n@asset()\ndef raw() -> dict:\n    return {"n": 1}\n\n\n'
    (tmp_path / "pipeline.py").write_text(header + snippet)
    documented = next(
        b for b in blocks(body, "") if b.startswith("$ barca list pipeline.py --pretty")
    )
    proc = barca(binary, tmp_path, "list", "pipeline.py", "--pretty")
    assert proc.returncode == 2
    assert proc.stderr == documented.split("\n", 1)[1]
    # Corrected as the message says, it plans.
    (tmp_path / "pipeline.py").write_text(header + snippet.replace("input=", "inputs="))
    nodes = result(barca(binary, tmp_path, "list", "pipeline.py", "--json"))["nodes"]
    assert {n["id"]: n["inputs"] for n in nodes}["pipeline.py:report"] == ["pipeline.py:raw"]

    # The table against the stubs a type checker reads (the Rust list is held to both by
    # `cargo test -p barca-python decorator_args`).
    rows = re.findall(r"^\| `@?(\w+)(?:\(\))?` \| (\w+) \| (.*) \|$", body, re.M)
    assert [r[0] for r in rows] == [
        "group", "asset", "sensor", "task", "sink",
        "partitions", "partitions_from", "batches", "batches_by", "collect", "asset_ref", "Schedule",
    ]  # fmt: skip
    for name, positional, keywords in rows:
        params = inspect.signature(getattr(stubs, name)).parameters.values()
        by_keyword = [p.name for p in params if p.kind in (p.KEYWORD_ONLY, p.POSITIONAL_OR_KEYWORD)]
        by_position = [
            p.name
            for p in params
            if p.kind == p.POSITIONAL_ONLY and (p.name != "fn" or name == "batches_by")
        ]
        assert by_keyword == ([] if keywords == "none" else re.findall(r"`(\w+)`", keywords)), name
        assert len(by_position) == {"none": 0, "one": 1}[positional], name


def test_assets_topic_unused_input_example(binary, topics, tmp_path):
    """The "Unused inputs" section: the example pipeline produces exactly the warning line and
    the JSON entry the manual prints, on every planning command, and exit 0."""
    body = topics["assets"]
    code = next(b for b in blocks(body, "python") if "is never used" in b)
    (tmp_path / "pipeline.py").write_text(code)
    documented_line = next(
        b.strip() for b in blocks(body, "") if b.startswith("[barca] warning: pipeline.py:report")
    )
    documented_json = json.loads(next(b for b in blocks(body, "json") if "unused_input" in b))
    for args in (
        ["plan", "pipeline.py"],
        ["get", "report", "pipeline.py", "--json"],
        ["get", "report", "pipeline.py", "--dry-run", "--json"],
        ["get", "pipeline.py", "--json"],
    ):
        proc = barca(binary, tmp_path, *args)
        out = result(proc)
        assert documented_line in proc.stderr.splitlines(), (args, proc.stderr)
        [warning] = out["warnings"]
        assert {k: warning[k] for k in ("kind", "node", "param")} == {
            k: documented_json[k] for k in ("kind", "node", "param")
        }
        assert "[barca] warning: " + warning["message"] == documented_line
        assert warning["message"].startswith(documented_json["message"].removesuffix("..."))
    # "not about other steps in the file": `raw` alone has nothing to report.
    proc = barca(binary, tmp_path, "get", "raw", "pipeline.py", "--json")
    assert result(proc)["warnings"] == [] and "warning" not in proc.stderr
    # "`barca list` and `barca status` do not report it."
    for cmd in ("list", "status"):
        proc = barca(binary, tmp_path, cmd, "pipeline.py", "--json")
        assert "warnings" not in result(proc) and "never uses" not in proc.stderr
    # The fix the message names: `_raw` is ordering only, receives None, and is not flagged.
    fixed = code.replace('{"raw": raw}', '{"_raw": raw}').replace(
        "report(raw: list)", "report(_raw)"
    )
    assert fixed != code
    (tmp_path / "pipeline.py").write_text(fixed.replace("return 42", "return _raw"))
    proc = barca(binary, tmp_path, "get", "report", "pipeline.py", "--json")
    out = result(proc)
    assert out["warnings"] == [] and out["final_output"] is None
    assert "warning" not in proc.stderr


def test_site_ordering_only_pattern_example_runs(binary, tmp_path):
    """The site's "Ordering-Only Dependencies" page: its "right way" example runs, in order,
    without the unused-input warning. (The page is not a manual topic, so it is read from the
    repository; the helpers it calls but does not define are stubbed.)"""
    page = Path(__file__).resolve().parents[2] / (
        "site/src/content/docs/recipes/ordering-only-deps.md"
    )
    if not page.exists():
        pytest.skip("site docs are not in this checkout")
    code = blocks(page.read_text(), "python")[0]
    assert "def seed_data(_migrate):" in code
    stubs = (
        "\n\ndef run_migrations():\n    open('order.log', 'a').write('migrate\\n')\n"
        "\n\ndef insert_seed_records():\n    open('order.log', 'a').write('seed\\n')\n"
    )
    (tmp_path / "pipeline.py").write_text(code + stubs)
    proc = barca(binary, tmp_path, "run", "seed_data", "pipeline.py", "--json")
    out = result(proc)
    assert out["status"] == "success" and out["warnings"] == []
    assert "warning" not in proc.stderr
    assert (tmp_path / "order.log").read_text() == "migrate\nseed\n"
    # Without the parameter the step cannot be called: barca passes `_migrate=None`, and says
    # so when it reads the file (#549), before `migrate` runs.
    (tmp_path / "order.log").unlink()
    broken = code.replace("def seed_data(_migrate):", "def seed_data():")
    (tmp_path / "pipeline.py").write_text(broken + stubs)
    proc = barca(binary, tmp_path, "run", "seed_data", "pipeline.py", "--json")
    assert proc.returncode == 2, proc.stderr
    assert (
        "the inputs= key `_migrate` is not a parameter: seed_data() takes no parameters."
        in proc.stderr
    )
    assert "Add a parameter `_migrate` to seed_data(), or remove the key." in proc.stderr
    assert not (tmp_path / "order.log").exists()


def test_scheduling_topic_example(binary, topics, tmp_path):
    write_example(topics, "scheduling", tmp_path)
    nodes = result(barca(binary, tmp_path, "list", "pipeline.py", "--json"))["nodes"]
    assert {n["id"].split(":")[1] for n in nodes} == {
        "inbox",
        "orders",
        "hourly_summary",
        "send_report",
        "daily_report",
        "heartbeat",
    }
    (tmp_path / "inbox.txt").write_text("a")
    sent = result(barca(binary, tmp_path, "run", "send_report", "pipeline.py"))
    assert sent["status"] == "success"
    report = result(barca(binary, tmp_path, "get", "daily_report", "pipeline.py"))
    assert report["final_output"] == {"rows": 1}
    beat = barca(binary, tmp_path, "run", "heartbeat", "pipeline.py")
    assert result(beat)["status"] == "success"


def test_scheduling_topic_manual_example(binary, topics, tmp_path):
    """`Manual` pins itself in `barca get`: the note and the never-computed error it shows."""
    code = blocks(topics["scheduling"], "python")[2]
    assert "freshness=Manual" in code
    (tmp_path / "pipeline.py").write_text(code)
    (tmp_path / "prices.txt").write_text("p1")
    never = barca(binary, tmp_path, "get", "report", "pipeline.py")
    assert never.returncode == 2, never.stderr
    assert "barca get baseline pipeline.py --refresh baseline" in never.stderr
    fixed = barca(binary, tmp_path, "get", "baseline", "pipeline.py", "--refresh", "baseline")
    assert result(fixed)["final_output"] == {"baseline": "p1"}
    (tmp_path / "prices.txt").write_text("p2")
    pinned = barca(binary, tmp_path, "get", "report", "pipeline.py")
    assert result(pinned)["final_output"] == {"baseline": "p1", "etag": "p2"}
    note = re.search(r"^\[barca\] note: baseline is Manual and stale.*$", pinned.stderr, re.M)
    assert note and note.group(0) in topics["scheduling"], pinned.stderr


def test_example_deploy_task(binary, topics, tmp_path):
    write_example(topics, "examples/deploy-task", tmp_path)
    assert result(barca(binary, tmp_path, "run", "deploy", "pipeline.py"))["steps_executed"] == 2
    assert result(barca(binary, tmp_path, "run", "deploy", "pipeline.py"))["steps_executed"] == 1
    refreshed = barca(binary, tmp_path, "run", "deploy", "pipeline.py", "--refresh", "model")
    assert result(refreshed)["steps_executed"] == 2
    only = barca(
        binary, tmp_path, "run", "deploy", "pipeline.py", "--refresh", "model", "--no-cascade"
    )
    assert result(only)["steps_executed"] == 2  # nothing besides the task is downstream of model
    wrong = barca(binary, tmp_path, "get", "deploy", "pipeline.py")
    assert wrong.returncode == 2 and "barca run" in wrong.stderr


def test_types_topic_example_reads_one_parquet_two_ways(binary, topics, tmp_path, monkeypatch):
    pytest.importorskip("duckdb")
    pytest.importorskip("polars")
    pytest.importorskip("pyarrow")
    write_example(topics, "types", tmp_path)
    total = result(barca(binary, tmp_path, "get", "total", "pipeline.py"))
    assert total["final_output"] == {"total": 9.5}
    pointer = result(
        barca(binary, tmp_path, "get", "as_polars", "pipeline.py", "-o", "path", "--json")
    )
    assert pointer["final_output"]["_barca_artifact"]["format"] == "parquet"
    lazy = result(barca(binary, tmp_path, "get", "big_ids", "pipeline.py", "-o", "path", "--json"))
    assert lazy["final_output"]["_barca_artifact"]["format"] == "parquet"

    import barca as barca_api

    monkeypatch.chdir(tmp_path)
    df = barca_api.get("as_polars", "pipeline.py")  # the Python API loads parquet for you
    assert df["doubled"].tolist() == [19.0]
    assert barca_api.get("big_ids", "pipeline.py")["id"].tolist() == [1]


def test_assets_topic_env_example(binary, topics, tmp_path):
    """`@asset(env=[...])`: declared values are hashed, reported, and secrets redacted."""
    import os

    code = next(c for c in blocks(topics["assets"], "python") if "env=[" in c)
    (tmp_path / "pipeline.py").write_text(code)

    def get(**env):
        base = {k: v for k, v in os.environ.items() if k not in ("SOURCE_CSV", "API_TOKEN")}
        return subprocess.run(
            [binary, "get", "summary", "pipeline.py", "--agent", "-o", "value", "--json"],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            env={**base, **env},
        )

    first = get(SOURCE_CSV="a.csv")
    out = result(first)
    assert out["steps_executed"] == 2
    assert out["final_output"] == {"from": "a.csv"}
    raw = next(s for s in out["steps"] if s["id"] == "pipeline.py:raw")
    assert raw["env"] == {"API_TOKEN": None, "SOURCE_CSV": "a.csv"}
    summary = next(s for s in out["steps"] if s["id"] == "pipeline.py:summary")
    assert "env" not in summary  # declares nothing
    assert "env API_TOKEN=<unset> SOURCE_CSV=a.csv" in first.stderr

    cached = get(SOURCE_CSV="a.csv")
    assert result(cached)["steps_executed"] == 0
    assert "step:pipeline.py:raw cached env API_TOKEN=<unset> SOURCE_CSV=a.csv" in cached.stderr

    changed = result(get(SOURCE_CSV="b.csv"))
    assert changed["steps_executed"] == 2  # raw and everything downstream
    assert changed["final_output"] == {"from": "b.csv"}

    # A secret is part of the hash but never printed.
    secret = get(SOURCE_CSV="b.csv", API_TOKEN="hunter2")
    out = result(secret)
    assert out["steps_executed"] == 1  # token changed, raw returned identical bytes
    raw = next(s for s in out["steps"] if s["id"] == "pipeline.py:raw")
    assert raw["env"]["API_TOKEN"] == "<redacted>"
    assert "hunter2" not in secret.stdout + secret.stderr
    assert "API_TOKEN=<redacted>" in secret.stderr

    # Unset and empty are different values.
    assert result(get(SOURCE_CSV="b.csv", API_TOKEN=""))["steps_executed"] == 1

    nodes = result(barca(binary, tmp_path, "list", "pipeline.py", "--json"))["nodes"]
    by_id = {n["id"]: n for n in nodes}
    assert by_id["pipeline.py:raw"]["env"] == ["SOURCE_CSV", "API_TOKEN"]
    assert by_id["pipeline.py:summary"]["env"] == []
    table = barca(binary, tmp_path, "list", "pipeline.py", "--pretty").stdout
    assert "ENV" in table.splitlines()[0] and "SOURCE_CSV, API_TOKEN" in table


DOTENV_PIPELINE = """
import os
from pathlib import Path

from barca import asset

# What `load_dotenv()` does by default: the environment wins over the file.
for line in (Path(__file__).parent / ".env").read_text().splitlines():
    key, _, value = line.partition("=")
    os.environ.setdefault(key.strip(), value.strip().strip("'\\""))


@asset(env=["SOURCE_CSV"])
def raw() -> dict:
    return {"source": os.environ.get("SOURCE_CSV", "default.csv")}
"""


def test_assets_topic_env_from_the_projects_dotenv(binary, topics, tmp_path):
    """`barca docs assets`: a declared variable unset in barca's environment is read from the
    project's `.env`, so editing it there re-runs the asset; the environment wins (#575)."""
    import os

    assert "editing `SOURCE_CSV=b.csv` in `.env` re-runs `raw`" in topics["assets"]
    (tmp_path / "pipeline.py").write_text(DOTENV_PIPELINE)
    dotenv = tmp_path / ".env"

    def get(**env):
        base = {k: v for k, v in os.environ.items() if k != "SOURCE_CSV"}
        out = result(
            subprocess.run(
                [binary, "get", "raw", "pipeline.py", "-o", "value", "--json"],
                cwd=tmp_path,
                capture_output=True,
                text=True,
                env={**base, **env},
            )
        )
        return out["steps_executed"], out["final_output"]["source"], out["steps"][0]["env"]

    dotenv.write_text("# loaded by pipeline.py\nSOURCE_CSV='a.csv'\n")
    assert get() == (1, "a.csv", {"SOURCE_CSV": "a.csv"})
    assert get() == (0, "a.csv", {"SOURCE_CSV": "a.csv"})
    dotenv.write_text("SOURCE_CSV=b.csv\n")
    assert get() == (1, "b.csv", {"SOURCE_CSV": "b.csv"})
    # The environment wins over the file, in barca as in the pipeline.
    assert get(SOURCE_CSV="c.csv") == (1, "c.csv", {"SOURCE_CSV": "c.csv"})
    assert get() == (0, "b.csv", {"SOURCE_CSV": "b.csv"})


def test_env_must_be_a_literal_list(binary, tmp_path):
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset\n\nNAMES = ['A']\n\n\n"
        "@asset(env=NAMES)\ndef a() -> int:\n    return 1\n"
    )
    proc = barca(binary, tmp_path, "list", "pipeline.py")
    assert proc.returncode == 2  # a parse error is a usage error
    error = json.loads(
        next(line for line in reversed(proc.stderr.splitlines()) if line.startswith("{"))
    )["error"]  # JSON when piped
    assert "invalid env=" in error and 'env=["SOURCE_CSV"' in error


def steps(run: dict) -> dict:
    return {s["id"].split(":")[-1]: s for s in run["steps"]}


def test_tasks_topic_example(binary, topics, tmp_path):
    write_example(topics, "tasks", tmp_path)

    # send_email receives the report: the asset runs, then the task.
    first = barca(binary, tmp_path, "run", "send_email", "pipeline.py")
    assert "sending report with 42 rows" not in first.stderr
    recorded = barca(binary, tmp_path, "logs", result(first)["run_id"], "--json")
    assert any(row["line"] == "sending report with 42 rows" for row in json.loads(recorded.stdout))
    assert {k: v["status"] for k, v in steps(result(first)).items()} == {
        "report": "ran",
        "send_email": "ran",
    }

    # "task runs; upstream assets come from cache"
    again = result(barca(binary, tmp_path, "run", "send_email", "pipeline.py"))
    assert steps(again)["report"]["status"] == "cached"
    assert steps(again)["send_email"]["status"] == "ran"

    # --refresh report / --no-cascade / --refresh-all re-materialize report.
    for flags in (
        ["--refresh", "report"],
        ["--refresh", "report", "--no-cascade"],
        ["--refresh-all"],
    ):
        run = result(barca(binary, tmp_path, "run", "send_email", "pipeline.py", *flags))
        assert steps(run)["report"]["status"] == "ran", flags

    # notify runs after migrate; `_migrate` is ordering only and receives None.
    notify = barca(binary, tmp_path, "run", "notify", "pipeline.py")
    assert set(steps(result(notify))) == {"migrate", "notify"}
    recorded = barca(binary, tmp_path, "logs", result(notify)["run_id"], "--json")
    lines = [row["line"] for row in json.loads(recorded.stdout)]
    assert lines.index("migrating") < lines.index("migration done")

    # get on a task is an error; a bare get never runs tasks and says how to run them.
    wrong = barca(binary, tmp_path, "get", "send_email", "pipeline.py")
    assert wrong.returncode == 2 and "barca run" in wrong.stderr
    bare = barca(binary, tmp_path, "get", "pipeline.py")
    assert set(steps(result(bare))) == {"report"}
    assert "barca run" in bare.stderr


def test_tasks_topic_fan_out_example(binary, topics, tmp_path):
    """Fan-out: a branch returns a dict holding a date and a set, one branch raises."""
    code = blocks(topics["tasks"], "python")[2]
    assert "def check_all" in code
    (tmp_path / "pipeline.py").write_text(code)
    doc = result(barca(binary, tmp_path, "run", "check_all", "pipeline.py"))
    assert doc["final_output"] == {
        "checked": ["2026-01-02", "2026-01-02"],
        "failed": ["ap"],
        "zones": ["a", "b"],
    }
    # The value the topic prints is this one.
    printed = re.search(r"^# final_output: (.*)$", topics["tasks"], re.M)
    assert printed and json.loads(printed.group(1)) == doc["final_output"]


def test_tasks_topic_what_a_branch_may_return(binary, topics, tmp_path):
    """Every sentence of "What a branch may return", "When a branch fails" and "Limits"."""
    (tmp_path / "pipeline.py").write_text(
        """
import datetime
from functools import partial

from barca import ParallelError, asset, parallel, task


@task()
def value(kind: str):
    return {"tuple": (1, 2), "keys": {1: "a"}, "none": None, "set": {1, 2}}[kind]


@task()
def raises(i: int):
    raise ValueError("boom")


@task()
def handle(i: int):
    return open(__file__)


@task()
def kind_of(x) -> str:
    return type(x).__name__


@task()
def values() -> list:
    out = parallel(*(partial(value, k) for k in ["tuple", "keys", "none", "set"]))
    failed = parallel(partial(raises, 0))[0]
    return [repr(v) for v in out] + [isinstance(failed, ParallelError), failed.error.splitlines()[0]]


@task()
def unpassable() -> list:
    return parallel(partial(value, "set"), partial(handle, 1))


@task()
def set_argument() -> list:
    return parallel(partial(kind_of, {1, 2}))


@task()
def tuple_argument() -> list:
    return parallel(partial(kind_of, (1, 2)))


@asset()
def from_an_asset() -> list:
    return [sorted(v) for v in parallel(partial(value, "set"))]
"""
    )
    doc = result(barca(binary, tmp_path, "run", "values", "pipeline.py"))
    assert doc["final_output"] == [
        "[1, 2]",  # a tuple comes back as a list
        "{'1': 'a'}",  # non-string keys as strings
        "None",
        "{1, 2}",
        True,
        "ValueError: boom",
    ]

    proc = barca(binary, tmp_path, "run", "unpassable", "pipeline.py")
    assert proc.returncode == 1
    error = json.loads(proc.stdout)["error"]
    quoted = " ".join(blocks(topics["tasks"], "")[0].split())
    assert error.startswith(quoted), (error, quoted)

    proc = barca(binary, tmp_path, "run", "set_argument", "pipeline.py")
    assert proc.returncode == 1 and "TypeError" in json.loads(proc.stdout)["error"]
    doc = result(barca(binary, tmp_path, "run", "tuple_argument", "pipeline.py"))
    assert doc["final_output"] == ["list"]

    # From an asset the branches run; served from cache, the asset does not call them again.
    first = result(barca(binary, tmp_path, "get", "from_an_asset", "pipeline.py"))
    assert first["final_output"] == [[1, 2]] and first["steps_executed"] == 1
    again = result(barca(binary, tmp_path, "get", "from_an_asset", "pipeline.py"))
    assert again["final_output"] == [[1, 2]] and again["steps_executed"] == 0

    # What the branches returned is gone with the runs; the artifact directory holds the
    # results of the steps that finished and nothing per branch.
    barca_dir = tmp_path / ".barca"
    assert [p for p in (barca_dir / "branches").rglob("*") if p.is_file()] == []
    assert sorted(p.name for p in (barca_dir / "artifacts").iterdir()) == [
        "pipeline.py--from_an_asset",
        "pipeline.py--tuple_argument",
        "pipeline.py--values",
    ]


def test_sinks_topic_example(binary, topics, tmp_path):
    pytest.importorskip("pyarrow")
    pd = pytest.importorskip("pandas")

    code = next(c for c in blocks(topics["sinks"], "python") if "s3://my-bucket" in c)
    remote = "s3://my-bucket/exports/orders.parquet"
    assert remote in code
    # Same pipeline, with the remote sink pointed at a local path.
    (tmp_path / "pipeline.py").write_text(code.replace(remote, "./remote/orders.parquet"))
    result(barca(binary, tmp_path, "get", "--sinks", "declared", "pipeline.py"))
    expected = [{"id": 1, "amount": 9.5}, {"id": 2, "amount": 20.0}]
    for path in ("exports/orders.parquet", "remote/orders.parquet"):
        assert pd.read_parquet(tmp_path / path).to_dict("records") == expected, path
    assert json.loads((tmp_path / "exports" / "summary.json").read_text()) == {"orders": 2}


def test_sinks_topic_dataset_example(binary, topics, tmp_path):
    """ "Dataset sinks": the example writes exactly the layout shown, and the query shown reads
    it back as one table."""
    duckdb = pytest.importorskip("duckdb")
    body = topics["sinks"]
    code = next(b for b in blocks(body, "python") if "partition_by=" in b)
    (tmp_path / "pipeline.py").write_text(code)
    result(barca(binary, tmp_path, "get", "--sinks", "declared", "scored", "pipeline.py"))
    shown = next(b for b in blocks(body, "") if b.startswith("exports/scored/_barca_sink.json"))
    written = sorted(
        p.relative_to(tmp_path).as_posix() for p in (tmp_path / "exports").rglob("*") if p.is_file()
    )
    assert written == shown.strip().splitlines()
    query = next(b for b in blocks(body, "sql") if "hive_partitioning" in b)
    con = duckdb.connect()  # held: duckdb 1.4 closes an unreferenced connection mid-query
    rows = con.sql(query.replace("exports/", f"{tmp_path}/exports/")).fetchall()
    assert sorted((r[0], str(r[1]), r[2]) for r in rows) == [
        ("r1", "2026-10-21", 1.0),
        ("r1", "2026-10-22", 5.0),
        ("r2", "2026-10-21", 1.0),
        ("r2", "2026-10-22", 5.0),
    ]


def sink_failure(run: subprocess.CompletedProcess) -> dict:
    """`barca docs sinks`: a sink that cannot be prepared fails its step, exit 1, a
    step_failed envelope."""
    assert run.returncode == 1, run.stderr
    envelope = json.loads([line for line in run.stderr.splitlines() if line.startswith("{")][-1])
    assert envelope["kind"] == "step_failed" and envelope["node"] == "pipeline.py:banana"
    assert "SinkError: sink " in envelope["error"], envelope
    return envelope


def test_a_parquet_sink_of_a_non_frame_fails_the_step(binary, tmp_path):
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset, sink\n\n\n"
        "@asset()\n"
        "def banana() -> dict:\n    return {'a': 1}\nsink('./exports/banana.parquet', asset=banana)\n"
    )
    run = barca(binary, tmp_path, "get", "--sinks", "declared", "banana", "pipeline.py")
    assert "cannot be written as parquet" in sink_failure(run)["error"]
    assert not (tmp_path / "exports" / "banana.parquet").exists()


def test_a_sink_whose_destination_refuses_it_is_owed(binary, tmp_path):
    """`barca docs sinks`, "Computed and published": the step and the run succeed, the run's
    JSON has `sinks`, a warning names the step and the sink."""
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset, sink\n\n\n"
        "@asset()\n"
        "def banana() -> dict:\n    return {'a': 1}\nsink('nosuchscheme://bucket/x.json', asset=banana)\n"
    )
    run = barca(binary, tmp_path, "get", "--sinks", "declared", "banana", "pipeline.py")
    owed = result(run)["sinks"]
    assert owed["owed"] == 1 and owed["nodes"] == ["pipeline.py:banana"], owed
    assert "nosuchscheme" in owed["error"], owed
    assert (
        "[barca] warning: 1 sink not published "
        "(pipeline.py:banana -> nosuchscheme://bucket/x.json)" in run.stderr
    ), run.stderr


def test_partitioned_sinks_insert_the_key_before_the_extension(binary, tmp_path):
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset, partitions, sink\n\n\n"
        "@asset(partitions={'region': partitions(['emea', 'amer'])})\n"
        ""
        "def per_region(region: str) -> dict:\n    return {'region': region}\nsink('./out/out.json', asset=per_region)\n"
    )
    result(barca(binary, tmp_path, "get", "--sinks", "declared", "per_region", "pipeline.py"))
    written = sorted(p.name for p in (tmp_path / "out").iterdir())
    assert written == ["out_region_amer.json", "out_region_emea.json"]


def test_tasks_topic_several_targets_example(binary, topics, tmp_path):
    (tmp_path / "pipeline.py").write_text(blocks(topics["tasks"], "python")[1])
    targets = "validate_registry,validate_names"
    dry = result(barca(binary, tmp_path, "run", targets, "pipeline.py", "--dry-run"))
    assert list(dry["targets"]) == ["validate_registry", "validate_names"]
    assert dry["targets"]["validate_names"]["summary"]["will_run"] == 2  # registry + the check
    assert dry["summary"]["will_run"] == 3
    first = result(barca(binary, tmp_path, "run", targets, "pipeline.py"))
    assert first["steps_executed"] == 3  # registry materializes once for both checks
    assert [s["id"] for s in first["steps"]].count("pipeline.py:registry") == 1
    assert first["targets"] == {
        "validate_registry": {"status": "success", "final_output": {"models": 2}},
        "validate_names": {"status": "success", "final_output": {"lowercase": True}},
    }
    assert "final_output" not in first
    second = result(barca(binary, tmp_path, "run", targets, "pipeline.py"))
    assert second["steps_executed"] == 2  # registry from cache; the tasks always re-run


def test_cache_topic_external_data_sensor_example(binary, topics, tmp_path):
    """The CSV sensor re-runs its consumers when the data changes in place, and only then; a
    dry run predicts from the sensor's last output, and is `unknown` before it ever ran (#183)."""
    (code,) = (
        b
        for b in blocks(topics["external-data"], "python")
        if "def orders_csv" in b and "@asset" in b
    )
    (tmp_path / "pipeline.py").write_text(code)
    (tmp_path / "orders.csv").write_text("id,total\n1,10\n")

    def get(*extra: str) -> dict:
        return result(barca(binary, tmp_path, "get", "silver", "pipeline.py", *extra))

    def by_name(r: dict) -> dict:
        return {s["id"].split(":")[-1]: s for s in r["steps"]}

    never = by_name(get("--dry-run"))
    assert never["bronze"]["action"] == "unknown"
    assert never["bronze"]["reason"] == "sensor_output_unknown"
    assert never["silver"]["action"] == "unknown"

    first = get()
    assert first["steps_executed"] == 3 and first["final_output"] == 2

    second = get()
    assert second["steps_executed"] == 1, "only the sensor runs when the text is unchanged"
    assert by_name(second)["bronze"]["status"] == "cached"

    (tmp_path / "orders.csv").write_text("id,total\n1,10\n2,20\n")
    dry = by_name(get("--dry-run"))
    assert dry["bronze"]["action"] == "cached"
    assert (
        "assumes sensor 'orders_csv' returns the same value as its last run"
        in dry["bronze"]["detail"]
    )
    third = get()
    assert third["steps_executed"] == 3 and third["final_output"] == 3
    assert by_name(third)["bronze"]["status"] == "ran"
    assert by_name(third)["silver"]["status"] == "ran"

    # The trap block: a value that changes every run, flagged in the text.
    (trap,) = (b for b in blocks(topics["external-data"], "python") if "checked_at" in b)
    assert "re-runs bronze every time" in trap


def test_cache_topic_cutoff_example(binary, topics, tmp_path):
    """`@asset(cutoff=True)`: a rerun that writes the same bytes leaves every key below it
    cached; an edit to it makes what reads it `unknown` in a dry run (#628)."""
    (code,) = (b for b in blocks(topics["external-data"], "python") if "cutoff=True" in b)
    (tmp_path / "pipeline.py").write_text(code)
    (tmp_path / "rate.txt").write_text("0.91")

    def get(*extra: str) -> dict:
        return result(barca(binary, tmp_path, "get", "billed", "pipeline.py", "--json", *extra))

    def by_name(r: dict) -> dict:
        return {s["id"].split(":")[-1]: s for s in r["steps"]}

    first = get()
    assert first["steps_executed"] == 5  # the sensor, rates and three customers

    (tmp_path / "rate.txt").write_text("0.93")
    second = by_name(get())
    assert second["rates"]["status"] == "ran"
    assert second["billed"]["status"] == "cached"

    path = tmp_path / "pipeline.py"
    path.write_text(path.read_text().replace("round(raw, 1)}", "round(raw, 1) + 0.0}"))
    dry = by_name(get("--dry-run"))
    assert dry["rates"]["action"] == "run"
    assert dry["billed"]["action"] == "unknown"
    assert dry["billed"]["reason"] == "cutoff_pending"


def test_cache_topic_helper_module_example(binary, topics, tmp_path):
    """Editing a used helper re-runs the step, editing an unused one doesn't, and every spelling
    of the pipeline path computes the same run hash (#178)."""
    helpers, pipeline = (b for b in blocks(topics["cache"], "python") if "helpers" in b)
    assert helpers.startswith("# helpers.py") and pipeline.startswith("# pipeline.py")
    (tmp_path / "helpers.py").write_text(helpers)
    (tmp_path / "pipeline.py").write_text(pipeline)

    def get() -> dict:
        return result(barca(binary, tmp_path, "get", "rows", "pipeline.py"))

    first = get()
    assert first["steps_executed"] == 1 and first["final_output"] == [1, 2]
    assert get()["steps_executed"] == 0

    (tmp_path / "helpers.py").write_text(helpers.replace("editing this", "edited, this"))
    assert get()["steps_executed"] == 0, "editing an unused helper re-runs nothing"

    (tmp_path / "helpers.py").write_text(helpers.replace("if r]", "if r] + [3]"))
    edited = get()
    assert edited["steps_executed"] == 1 and edited["final_output"] == [1, 2, 3]

    def run_hash(cwd: Path, arg: str) -> str:
        status = result(barca(binary, cwd, "status", "rows", arg, "--json"))
        return status["nodes"][0]["cache"]["run_hash"]

    spellings = [
        (tmp_path, "pipeline.py"),
        (tmp_path, "./pipeline.py"),
        (tmp_path, str(tmp_path / "pipeline.py")),
        (tmp_path.parent, f"{tmp_path.name}/pipeline.py"),
    ]
    assert len({run_hash(cwd, arg) for cwd, arg in spellings}) == 1


def test_status_topic_example(binary, topics, tmp_path):
    pytest.importorskip("pyarrow")
    write_example(topics, "status", tmp_path)
    assert result(barca(binary, tmp_path, "get", "total", "pipeline.py"))["run_id"]
    table = barca(binary, tmp_path, "status", "pipeline.py", "--pretty")
    assert table.returncode == 0, table.stderr
    assert "3 rows x 2 cols" in table.stdout and "dict (1 key)" in table.stdout
    assert "2 cached, 0 stale, 0 never run, 0 partial, 0 unknown, 1 always run" in table.stdout
    doc = result(barca(binary, tmp_path, "status", "total", "pipeline.py", "--json"))
    assert doc["target"] == "total"
    by = {n["name"]: n for n in doc["nodes"]}
    assert list(by) == ["orders", "total"]
    assert by["orders"]["shape"]["columns"] == [
        {"name": "id", "type": "int64"},
        {"name": "amount", "type": "double"},
    ]
    assert by["orders"]["cache"]["artifact"] == by["orders"]["last_materialization"]["artifact"]
    sampled = result(barca(binary, tmp_path, "status", "pipeline.py", "--json", "--sample", "2"))
    assert len({n["name"]: n for n in sampled["nodes"]}["orders"]["shape"]["sample"]) == 2


# ─── Machine-readable inspection commands ─────────────────────────────────────


def test_json_inspection_commands(binary, tmp_path):
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset\n\n\n"
        "@asset()\ndef numbers() -> list:\n    return [1, 2, 3]\n\n\n"
        '@asset(inputs={"nums": numbers})\ndef total(nums: list) -> dict:\n'
        '    return {"total": sum(nums)}\n'
    )
    listing = result(barca(binary, tmp_path, "list", "pipeline.py", "--json"))
    assert listing["total"] == 2 and listing["truncated"] is False
    by_id = {n["id"]: n for n in listing["nodes"]}
    assert by_id["pipeline.py:total"]["inputs"] == ["pipeline.py:numbers"]
    assert by_id["pipeline.py:numbers"]["kind"] == "asset"

    assert result(barca(binary, tmp_path, "get", "total", "pipeline.py"))["steps_executed"] == 2
    history = result(barca(binary, tmp_path, "history", "--json"))
    assert history["total"] == 1 and history["runs"][0]["status"] == "success"
    stats = result(barca(binary, tmp_path, "stats", "total", "pipeline.py", "--json"))
    assert stats["id"] == "pipeline.py:total"
    assert barca(binary, tmp_path, "get", "total", "pipeline.py").stdout.count("\n") == 1


def test_big_inputs_topic_example(binary, topics, tmp_path, monkeypatch):
    pytest.importorskip("duckdb")
    pytest.importorskip("polars")
    pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    write_example(topics, "big-inputs", tmp_path)

    # Aggregate over a lazy relation: written as parquet, a pointer on stdout.
    per_bucket = result(
        barca(binary, tmp_path, "get", "per_bucket", "pipeline.py", "-o", "path", "--json")
    )
    assert per_bucket["final_output"]["_barca_artifact"]["format"] == "parquet"
    bucket_3 = result(
        barca(binary, tmp_path, "get", "bucket_3", "pipeline.py", "-o", "path", "--json")
    )
    assert bucket_3["final_output"]["_barca_artifact"]["format"] == "parquet"

    import barca as barca_api

    monkeypatch.chdir(tmp_path)
    assert barca_api.get("per_bucket", "pipeline.py")["n"].tolist() == [10000] * 10
    assert barca_api.get("bucket_3", "pipeline.py")["id"].min() == 3

    # The pandas path: narrow first, convert the small result.
    first = result(barca(binary, tmp_path, "get", "first_ids", "pipeline.py"))
    assert first["final_output"] == {"ids": [3, 13, 23, 33, 43]}

    # An ordering-only input runs after its upstream and warns about nothing.
    proc = barca(binary, tmp_path, "get", "after_events", "pipeline.py")
    assert result(proc)["final_output"] == {"ran": True}
    assert "warning" not in proc.stderr


def test_assets_topic_sort_by_example(binary, topics, tmp_path):
    """`@asset(sort_by=[...])` on a step without `batch=` (#1294): the table is stored in the
    declared order, a recompute writes the same bytes, and the `cutoff=True` reader stays
    cached. More: test_sort_by_unbatched.py."""
    import os

    import pyarrow.parquet as pq

    code = next(c for c in blocks(topics["assets"], "python") if "sort_by=[" in c)
    (tmp_path / "pipeline.py").write_text(code)
    (tmp_path / "barca.toml").write_text("")
    env = {**os.environ, "BARCA_REMOTE": "off"}

    def run(*args):
        proc = subprocess.run(
            [binary, "get", "report", "pipeline.py", "-o", "json", *args],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            env=env,
        )
        assert proc.returncode == 0, proc.stderr
        return json.loads(proc.stdout)

    def totals() -> Path:
        (path,) = (tmp_path / ".barca/artifacts/pipeline.py--totals").rglob("*.parquet")
        return path

    run()
    table = pq.read_table(totals())
    rows = list(zip(table.column("region").to_pylist(), table.column("day").to_pylist()))
    assert len(rows) == 15 and rows == sorted(rows)
    stored = totals().read_bytes()
    again = run("--refresh", "totals")
    by_id = {s["id"]: s for s in again["steps"]}
    assert by_id["pipeline.py:totals"]["status"] == "ran"
    assert "bytes_changed" not in by_id["pipeline.py:totals"]
    assert by_id["pipeline.py:report"]["status"] == "cached", again
    assert totals().read_bytes() == stored


def test_assets_topic_weight_example(binary, topics, tmp_path):
    """`@asset(weight=2)`: the plan, the dry run and doctor show the weights and the capacity,
    and a weight above the capacity warns. How many run at once: test_step_capacity.py."""
    import os

    code = next(c for c in blocks(topics["assets"], "python") if "weight=2" in c)
    (tmp_path / "pipeline.py").write_text(code)
    env = {**os.environ, "BARCA_REMOTE": "off", "BARCA_POOL_SIZE": "4", "BARCA_CAPACITY": "4"}

    def run(*args):
        return subprocess.run(
            [binary, *args], cwd=tmp_path, capture_output=True, text=True, env=env
        )

    plan = result(run("plan", "pipeline.py"))
    assert (plan["capacity"], plan["capacity_source"]) == (4, "BARCA_CAPACITY")
    assert plan["weights"] == {f"pipeline.py:embed_{x}": 2 for x in "abc"}
    dry = result(run("get", "pipeline.py", "--dry-run", "--json"))
    assert dry["capacity"] == 4
    assert {s["weight"] for s in dry["steps"]} == {2}
    out = result(run("get", "embed_a,embed_b,embed_c", "pipeline.py", "--json"))
    assert out["steps_executed"] == 3
    doctor = result(run("doctor", "pipeline.py", "--json"))
    assert next(c for c in doctor["checks"] if c["name"] == "capacity")["data"]["capacity"] == 4

    (tmp_path / "pipeline.py").write_text(code.replace("weight=2", "weight=8", 1))
    warned = run("plan", "pipeline.py")
    assert (
        "[barca] warning: 'embed_a' has weight=8, more than the capacity 4 (BARCA_CAPACITY); "
        "it runs alone" in warned.stderr
    )


def test_sql_topic_health_queries(binary, topics, tmp_path):
    """ "Health queries" (`barca docs sql`): every query of the section runs as written over
    the section's project, on this machine and on a server, and answers what the text shows
    (the seconds of a gap and the times apart, which move with the clock)."""
    import os
    import sqlite3
    import time

    from .served import Serve

    pytest.importorskip("duckdb")
    section = topics["sql"].split("\n## Health queries\n", 1)[1].split("\n## ", 1)[0]
    (tmp_path / "pipeline.py").write_text(blocks(section, "python")[0])
    gap, by_file, roots, no_path, overdue, queue_bound, outcomes, per_hour = blocks(section, "sql")
    shown = [b for b in blocks(section, "") if b.strip()]
    assert len(shown) == 8, "one answer shown under each query"

    # A store, as a project with a server has: a query that names a node (the tick outcomes
    # of `clean`) names its result view too, so with a server it runs on this machine.
    (tmp_path / "store").mkdir()
    (tmp_path / "barca.toml").write_text(f'[remote]\nuri = "{tmp_path / "store"}"\n')
    # Written an hour ago: a node that never ran is out of date since its file was last
    # changed, which is what its gap counts from.
    written = time.time() - 3600
    os.utime(tmp_path / "pipeline.py", (written, written))
    # `inbox` and `orders` computed once; `clean`, `reviewed`, `ledger` and `totals` never.
    result(barca(binary, tmp_path, "get", "orders", "pipeline.py"))
    # Two ticks of `inbox`, as a scheduling server records them (`schedule_ticks`): each
    # waited 400 seconds for a run slot, longer than the five minutes between ticks, and its
    # run failed before it reached `clean`.
    slot = int(time.time()) // 300 * 300 - 300
    targets = [
        ["pipeline.py:inbox", "rebuilt"],
        ["pipeline.py:orders", "up_to_date"],
        ["pipeline.py:clean", "not_reached"],
    ]
    with sqlite3.connect(tmp_path / ".barca" / "metadata.db") as db:
        for at in (slot, slot + 300):
            db.execute(
                "INSERT INTO schedule_ticks (schedule_id, scheduled_at, action, run_id,"
                " started_at, finished_at, run_status, queue_wait_seconds, rebuilt, up_to_date,"
                " failed, not_reached, targets)"
                " VALUES ('pipeline.py:inbox', ?, 'fired', ?, ?, ?, 'failed', 400, 1, 1, 0, 1, ?)",
                (at, f"tick-{at}", at + 400.0, at + 402.0, json.dumps(targets)),
            )
        # The second run was still queued at the next slot. Record the skip that
        # a live scheduler would have written, so this fixture stays on time.
        db.execute(
            "INSERT INTO schedule_ticks (schedule_id, scheduled_at, action, skipped_for)"
            " VALUES ('pipeline.py:inbox', ?, 'skipped', ?)",
            (slot + 600, f"tick-{slot + 300}"),
        )
    db.close()

    def slot_text(at: int) -> str:
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(at))

    def check(*server: str) -> None:
        def rows(query: str) -> list[dict]:
            out = result(barca(binary, tmp_path, "sql", *server, query, "--json"))
            assert not out["truncated"], out
            return out["rows"]

        def minute() -> int:
            return int(time.time()) // 60

        def asked(query: str) -> tuple[list[dict], range]:
            """The answer, and the minutes of the clock it may be as of."""
            before = minute()
            return rows(query), range(before, minute() + 1)

        def same_gap(gap_seconds: int, minutes: range) -> None:
            """`gap_seconds` is read at the start of the clock's minute (`barca docs
            status-fields`, "Root"), and each `barca sql` reads the clock itself. Two answers
            from the same minute are equal; with minutes between them, each of the four nodes
            (all `unbounded`: nothing brings them closer to fresh) is 60 seconds further behind
            per minute. Nothing else may differ."""
            later = gap_seconds - total["gap_seconds"]
            assert later in {4 * 60 * (m - t) for m in minutes for t in total_minutes}, (
                gap_seconds,
                total,
            )

        ((total,), total_minutes) = asked(gap)
        assert (total["not_fresh"], total["unbounded"]) == (4, 4), total
        # Four nodes, each out of date for the hour since the file was written.
        assert 4 * 3500 <= total["gap_seconds"] <= 4 * 3700, total

        ((file,), file_minutes) = asked(by_file)
        assert (file["file"], file["not_fresh"]) == ("pipeline.py", 4), file
        same_gap(file["gap_seconds"], file_minutes)

        held, held_minutes = asked(roots)
        assert [(r["root_kind"], r["root_node"], r["nodes"]) for r in held] == [
            ("no_schedule", "pipeline.py:ledger", 2),
            ("never_run", "pipeline.py:clean", 1),
            ("no_schedule", "pipeline.py:reviewed", 1),
        ], held
        # Every node that is not fresh is under one root: the roots add up to the gap. Exactly,
        # in one answer (one reading of the clock); and in the topic's own two queries, which
        # are two answers.
        (one,) = rows(
            "select sum(gap_seconds) as gap_seconds,"
            " sum(gap_seconds) filter (where root_id is not null) as under_a_root"
            " from barca.nodes"
        )
        assert one["under_a_root"] == one["gap_seconds"] > 0, one
        same_gap(sum(r["gap_seconds"] for r in held), held_minutes)

        unrefreshed = rows(no_path)
        assert [(r["name"], r["health"], r["root_node"]) for r in unrefreshed] == [
            ("ledger", "never_run", "pipeline.py:ledger"),
            ("reviewed", "never_run", "pipeline.py:reviewed"),
            ("totals", "never_run", "pipeline.py:ledger"),
        ], unrefreshed
        assert all(r["stale_since"] for r in unrefreshed), unrefreshed

        (missed,) = rows(overdue)
        assert missed["name"] == "clean" and missed["missed_ticks"] == 2, missed
        assert missed["refresh_schedule"] == "pipeline.py:inbox", missed
        assert missed["last_check_outcome"] == "not_reached", missed

        assert rows(queue_bound) == [
            {
                "id": "pipeline.py:inbox",
                "interval_seconds": 300,
                "typical_queue_wait_seconds": 400,
                "typical_run_seconds": None,
            }
        ]

        assert rows(outcomes) == [
            {
                "scheduled_at": slot_text(at),
                "outcome": "not_reached",
                "run_status": "failed",
                "queue_wait_seconds": 400.0,
            }
            for at in (slot + 300, slot)
        ]

        (hour,) = rows(per_hour)
        assert (hour["triggered_by"], hour["runs"]) == ("manual", 1), hour

        # A time is text: cast it to compute with it, as the topic says.
        (age,) = rows(
            "select epoch(now() - stale_since::timestamptz) >= 0 as behind,"
            " epoch(finished_at::timestamptz - started_at::timestamptz) as ran"
            " from barca.nodes, barca.ticks where name = 'ledger' and finished_at is not null limit 1"
        )
        assert age == {"behind": True, "ran": 2.0}, age

    check()
    # A server that only reads answers the same from the same records (`POST /sql/query`).
    with Serve(tmp_path, "--read-only") as server:
        check("--server", server.url)


def test_evaluate_topic_example(binary, topics, tmp_path):
    """`barca docs evaluate`: the example, on this machine, from Python and over HTTP."""
    import sys

    from .served import Serve

    topic = topics["evaluate"]
    write_example(topics, "evaluate", tmp_path)
    form = {"email": "eve@spam.example", "age": 17}
    (tmp_path / "form.json").write_text(json.dumps(form))
    shown, request = (json.loads(block) for block in blocks(topic, "json"))
    evaluate = ("evaluate", "validated", "risk_score", "pipeline.py", "--given")

    # Before the pipeline ran: an input outside the slice has no recorded result.
    refused = barca(binary, tmp_path, *evaluate, "raw_form=@form.json")
    assert refused.returncode == 2 and refused.stdout == "", refused
    assert "barca get blocked_domains" in refused.stderr
    assert not (tmp_path / ".barca" / "evaluate").exists()

    first = result(barca(binary, tmp_path, "get", "risk_score", "pipeline.py", "--json"))
    assert first["steps_executed"] == 4

    assert barca(binary, tmp_path, *evaluate, "raw_form=@form.json").returncode == 2
    evaluate = (*evaluate, 'blocked_domains=["spam.example"]', "--given")
    answer = result(barca(binary, tmp_path, *evaluate, "raw_form=@form.json"))
    kept = ("status", "steps_executed", "values", "targets", "warnings")
    assert {k: answer[k] for k in kept} == {k: shown[k] for k in kept}
    assert list(answer) == list(shown), "the keys, in the order the topic prints them"
    assert list(answer["values"]) == ["validated", "risk_score"]
    again = result(barca(binary, tmp_path, *evaluate, "raw_form=@form.json"))
    assert again["steps_executed"] == 0 and again["values"] == answer["values"]

    # The project is as the `get` left it: its own value, and no run of the evaluations.
    own = barca(binary, tmp_path, "get", "validated", "pipeline.py", "-o", "value")
    assert json.loads(own.stdout) == {"ok": True, "errors": []}
    history = result(barca(binary, tmp_path, "history", "--json"))
    assert {run["command"] for run in history["runs"]} == {"get"}
    asked = result(barca(binary, tmp_path, "history", "--triggered-by", "evaluation", "--json"))
    assert asked["runs"] == []
    assert sorted(p.name[0] for p in (tmp_path / ".barca" / "evaluate").iterdir()) == ["g"]

    # An inline value, as "Values" writes it.
    inline = result(
        barca(binary, tmp_path, *evaluate, 'raw_form={"email": "ada@example.com", "age": 36}')
    )
    assert inline["values"] == {"validated": {"ok": True, "errors": []}, "risk_score": 0.1}

    # "In Python".
    code = blocks(topic, "python")[1] + (
        '\nimport json\nprint(json.dumps([barca.evaluate("validated", "pipeline.py", '
        "given=given), out]))\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", code], cwd=tmp_path, capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr
    one, several = json.loads(done.stdout.splitlines()[-1])
    assert one == {"ok": False, "errors": ["email", "age"]}
    assert several == {"validated": one, "risk_score": 0.9}

    # "On a server" and "Over HTTP": the setting, the request and its answers.
    (tmp_path / "barca.toml").write_text(blocks(topic, "toml")[0])
    with Serve(tmp_path, "--no-schedule") as server:
        assert server.get("/health")["capabilities"]["evaluate"] is True
        status, body = server.request("POST", "/evaluate", request)
        assert status == 200 and body["status"] == "success", body
        assert body["values"] == shown["values"] and list(body) == list(shown)
        # Not listed under `[server] given`.
        unlisted = {"targets": ["validated"], "given": {"validated": []}}
        status, body = server.request("POST", "/evaluate", unlisted)
        assert status == 403 and "[server] given" in body["error"], body
        # A failed step is still 200.
        failing = {
            "targets": ["validated", "risk_score"],
            "given": {"raw_form": [1], "blocked_domains": []},
        }
        status, body = server.request("POST", "/evaluate", failing)
        assert status == 200 and body["status"] == "failed" and body["values"] == {}, body
        assert {t["failed_node"] for t in body["targets"].values()} == {"pipeline.py:validated"}
        # Without waiting: 202 and the run.
        status, body = server.request("POST", "/evaluate", {**request, "wait": False})
        assert status == 202 and set(body) == {
            "run_id",
            "status",
            "position",
            "queue",
            "waiting_for",
        }, body
        done = server.finished(body["run_id"])
        assert done["run"]["command"] == "evaluate"
        assert done["run"]["triggered_by"] == "evaluation"
        assert done["run"]["outcome"]["values"] == shown["values"]
        # Left out of the lists unless asked.
        assert {run["command"] for run in server.get("/history")["runs"]} == {"get"}
        listed = server.get("/history?triggered_by=evaluation")["runs"]
        assert len(listed) == 3 and {run["command"] for run in listed} == {"evaluate"}
