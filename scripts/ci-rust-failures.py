#!/usr/bin/env python3
"""Say which Rust tests failed where `gh` can read it (#1360).

    python3 scripts/ci-rust-failures.py rust-tests.log

Reads the output of `cargo nextest run --failure-output immediate-final` (colour off) and
writes, for a run that failed:

- one `::error title=rust-tests::<status> <test>` line on stdout for each test that did not
  pass, at most ten (GitHub keeps ten error annotations a step), which
  `gh api repos/<repo>/check-runs/<id>/annotations` returns;
- to $GITHUB_STEP_SUMMARY, the same names first and then the log from nextest's `Summary`
  line on, where it repeats the output of each of them. The names come first because a check
  run's `output.summary` keeps the beginning of a job summary: the tail of the log, which is
  what was written before, begins with a hundred tests that passed.

A log with no test that failed (the build did not compile, the filter matched nothing) gets
its last lines instead. Always exits 0: the step fails with nextest's own status.
"""

import os
import re
import sys

# `        FAIL [   0.412s] (  12/2136) barca-server::api state_targets_...`, and after the
# summary line the same without the counter. The statuses nextest gives a test that did not
# pass; `FLAKY` is one that passed on a retry, which no profile here asks for.
FAILED = re.compile(
    r"^\s*(FAIL|TIMEOUT|ABORT|SIGABRT|SIGSEGV|SIGKILL|SIGTERM|SIGBUS|SIGILL|SIGFPE|LEAK-FAIL|XFAIL|FLAKY)"
    r"(?: \d+/\d+)? \[[^\]]*\] (?:\(\s*\d+/\d+\) )?(.+?)\s*$"
)
SUMMARY = re.compile(r"^\s*Summary \[")
OUTPUT_BYTES = 60_000
ANNOTATIONS = 10


def failed_tests(lines: list[str]) -> list[tuple[str, str]]:
    """(status, test) for each test that did not pass, in the order first seen, once each."""
    seen: dict[str, str] = {}
    for line in lines:
        if found := FAILED.match(line):
            seen.setdefault(found[2], found[1])
    return [(status, test) for test, status in seen.items()]


def report(lines: list[str]) -> tuple[list[str], str]:
    """The annotation lines and the job summary for a failed run's log."""
    failed = failed_tests(lines)
    annotations = [
        "::error title=rust-tests::" + f"{status} {test}".replace("%", "%25")
        for status, test in failed[:ANNOTATIONS]
    ]
    if len(failed) > ANNOTATIONS:
        annotations[-1] += f" (and {len(failed) - ANNOTATIONS} more, see the job summary)"
    start = next((i for i, line in enumerate(lines) if SUMMARY.match(line)), None)
    if failed and start is not None:
        detail = "\n".join(lines[start:])[:OUTPUT_BYTES]
    else:
        detail = "\n".join(lines[-160:])[-OUTPUT_BYTES:]
    summary = "### Rust test failures\n\n"
    summary += "".join(f"- {status} `{test}`\n" for status, test in failed)
    if not failed:
        summary += "No test is reported as failed: the last lines of the log follow.\n"
    summary += "\n```text\n" + detail.replace("```", "'''") + "\n```\n"
    return annotations, summary


def main() -> int:
    with open(sys.argv[1], errors="replace") as log:
        lines = log.read().splitlines()
    annotations, summary = report(lines)
    for line in annotations:
        print(line, flush=True)
    if not annotations:
        print("::error title=rust-tests::the run failed and names no test: see the job summary")
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(path, "a") as out:
            out.write(summary)
    else:
        sys.stderr.write(summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
