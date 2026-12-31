"""What the run loop does to follow its nodes is counted, and stays a few things per node (#1237).

The count is in the run loop (`barca-run` `execution/in_flight.rs`, `OpenNodes::work`) and the coordinator
(`Coordinator::tag_work`), printed by `BARCA_TRACE_TIMING` as `run_loop_work W for N nodes read`.
It is the same on every machine, so this holds at 50 and at 300 nodes what
`scripts/perf-gate.py` holds at 20,000.
"""

import json
import re

from .helpers import barca, clean_env


def test_following_the_nodes_of_a_run_costs_the_same_for_each_whatever_their_number(tmp_path):
    """#1237: the run reads every node as it ends, with the rest of its phase loaded. What it
    looks at to do that (`run_loop_work`, counted in the run loop and the coordinator) is a few
    things per node; while it walked the nodes still open it was their number per node, and
    50,000 unpartitioned steps took 38 s where they had taken 6. The count does not depend on
    the machine: about 5 per node here at either size, 155 at 300 nodes with one walk back.
    """

    def work_per_node(layers: int) -> float:
        root = tmp_path / f"layers{layers}"
        root.mkdir()
        (root / "barca.toml").write_text("")
        width = 10
        lines = ["from barca import asset", ""]
        for layer in range(layers):
            for i in range(width):
                if layer == 0:
                    lines += ["@asset(cutoff=False)", f"def n0_{i}() -> int:", "    return 1", ""]
                else:
                    a, b = f"n{layer - 1}_{i}", f"n{layer - 1}_{(i + 1) % width}"
                    lines += [
                        f'@asset(cutoff=False, inputs={{"a": {a}, "b": {b}}})',
                        f"def n{layer}_{i}(a: int, b: int) -> int:",
                        "    return a + b",
                        "",
                    ]
        last = ", ".join(f'"x{i}": n{layers - 1}_{i}' for i in range(width))
        params = ", ".join(f"x{i}: int" for i in range(width))
        lines += [
            f"@asset(cutoff=False, inputs={{{last}}})",
            f"def done({params}) -> int:",
            "    return 0",
        ]
        (root / "p.py").write_text("\n".join(lines) + "\n")
        proc = barca(
            root,
            "get",
            "done",
            "p.py",
            "--json",
            env=clean_env(BARCA_TRACE_TIMING="1", BARCA_POOL_SIZE="2"),
        )
        assert proc.returncode == 0, proc.stderr[-2000:]
        nodes = layers * width + 1
        assert json.loads(proc.stdout)["steps_executed"] == nodes
        found = re.search(r"run_loop_work (\d+) for (\d+) nodes read", proc.stderr)
        assert found, proc.stderr[-2000:]
        looked, read = int(found.group(1)), int(found.group(2))
        # Every node is read as it ends, not at the end of the run.
        assert read == nodes, (read, nodes)
        return looked / read

    small, large = work_per_node(5), work_per_node(30)
    assert small < 10 and large < 10, (small, large)
    # Six times the nodes: a walk of the open ones would make each cost about six times more.
    assert large < 1.5 * small, (small, large)
