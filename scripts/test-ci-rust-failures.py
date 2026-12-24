#!/usr/bin/env python3
"""ci-rust-failures.py names the tests that failed, first, from nextest's own lines."""

from pathlib import Path
import runpy
import unittest

module = runpy.run_path(str(Path(__file__).with_name("ci-rust-failures.py")))
report, failed_tests = module["report"], module["failed_tests"]

# cargo-nextest 0.9.152, `--no-fail-fast --failure-output immediate-final`, colour off.
LOG = """\
    Starting 4 tests across 1 binary
        PASS [   0.024s] (1/4) nxt tests::passes
        FAIL [   0.023s] (2/4) nxt tests::a_failure
  stdout ───

    running 1 test
    test tests::a_failure ... FAILED

  stderr ───

    thread 'tests::a_failure' (157863773) panicked at src/lib.rs:4:55:
    assertion `left == right` failed: the message

     SIGABRT [   0.027s] (4/4) nxt tests::aborts
  stdout ───

    (test aborted with signal 6: SIGABRT)

     TIMEOUT [  60.004s] (3/4) nxt::api tests::waits
────────────
     Summary [   0.037s] 4 tests run: 1 passed, 3 failed, 0 skipped
        FAIL [   0.023s] (2/4) nxt tests::a_failure
  stderr ───

    assertion `left == right` failed: the message ``` 100%

     SIGABRT [   0.027s] (4/4) nxt tests::aborts
     TIMEOUT [  60.004s] (3/4) nxt::api tests::waits
error: test run failed
""".splitlines()


class Failures(unittest.TestCase):
    def test_each_failed_test_is_named_once_with_its_status(self):
        self.assertEqual(
            failed_tests(LOG),
            [
                ("FAIL", "nxt tests::a_failure"),
                ("SIGABRT", "nxt tests::aborts"),
                ("TIMEOUT", "nxt::api tests::waits"),
            ],
        )

    def test_the_names_come_before_the_output_and_the_output_is_from_the_summary_on(self):
        annotations, summary = report(LOG)
        self.assertEqual(
            annotations,
            [
                "::error title=rust-tests::FAIL nxt tests::a_failure",
                "::error title=rust-tests::SIGABRT nxt tests::aborts",
                "::error title=rust-tests::TIMEOUT nxt::api tests::waits",
            ],
        )
        names = summary.index("- TIMEOUT `nxt::api tests::waits`")
        detail = summary.index("Summary [")
        self.assertLess(names, detail)
        self.assertNotIn("PASS", summary)
        # The log cannot close the summary's code block.
        self.assertEqual(summary.count("```"), 2)
        self.assertIn("the message ''' 100%", summary)

    def test_more_failures_than_annotations_are_counted(self):
        log = [f"        FAIL [   0.1s] ({i}/40) crate tests::t{i}" for i in range(14)]
        annotations, summary = report(log)
        self.assertEqual(len(annotations), 10)
        self.assertTrue(annotations[-1].endswith("(and 4 more, see the job summary)"))
        self.assertEqual(summary.count("- FAIL"), 14)

    def test_a_run_that_names_no_test_gets_the_end_of_the_log(self):
        log = ["   Compiling a", "error[E0425]: cannot find value `x`", "error: could not compile"]
        annotations, summary = report(log)
        self.assertEqual(annotations, [])
        self.assertIn("No test is reported as failed", summary)
        self.assertIn("error[E0425]", summary)


if __name__ == "__main__":
    unittest.main()
