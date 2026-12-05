#!/usr/bin/env python3
"""Verify that misleading libtest successes cannot pass the selection gate."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("run-selected-rust-tests.py")


class RustTestSelection(unittest.TestCase):
    def run_selection(self, output, *filters, cargo_status=0, expected_suffix=None):
        with tempfile.TemporaryDirectory() as directory:
            cargo = Path(directory) / "cargo"
            cargo.write_text(
                '#!/bin/sh\nprintf "%s\\n" "$@" > "$TEST_ARGS"\n'
                'printf "%s" "$TEST_OUTPUT"\nexit "$TEST_STATUS"\n',
                encoding="utf-8",
            )
            cargo.chmod(0o700)
            args_file = Path(directory) / "args"
            env = dict(os.environ, PATH=f"{directory}:{os.environ['PATH']}",
                       TEST_OUTPUT=output, TEST_STATUS=str(cargo_status), TEST_ARGS=str(args_file))
            result = subprocess.run([sys.executable, SCRIPT, "-p", "fixture", "--lib", *filters],
                                    env=env, capture_output=True, text=True, timeout=10)
            if expected_suffix is not None:
                self.assertEqual(args_file.read_text().splitlines()[-len(expected_suffix):],
                                 expected_suffix)
            return result

    def test_zero_tests_cannot_pass(self):
        result = self.run_selection("running 0 tests\n")
        self.assertEqual(result.returncode, 1)
        self.assertIn("No Rust tests passed", result.stderr)

    def test_every_module_filter_must_match_a_passing_test(self):
        output = "test state::durable ... ok\ntest transport::remote ... ignored\n"
        result = self.run_selection(output, "state::", "transport::")
        self.assertEqual(result.returncode, 1)
        self.assertIn("filters: transport::", result.stderr)
        self.assertEqual(result.stdout, output)
        self.assertEqual(self.run_selection(output, "state::").returncode, 0)

    def test_exact_filter_cannot_be_satisfied_by_a_longer_name(self):
        output = "test state::durable_extra ... ok\n"
        self.assertEqual(self.run_selection(output, "--exact", "state::durable").returncode, 1)
        self.assertEqual(self.run_selection(output, "--exact", "state::durable_extra").returncode, 0)

    def test_exclusions_are_forwarded_and_do_not_allow_an_empty_suite(self):
        flags = ["--skip", "state::isolated", "--skip", "state::other"]
        result = self.run_selection("running 0 tests\n", *flags, expected_suffix=flags)
        self.assertEqual(result.returncode, 1)
        self.assertIn("No Rust tests passed", result.stderr)

    def test_cargo_failure_is_preserved_even_if_a_test_passed(self):
        result = self.run_selection("test state::durable ... ok\n", "state::", cargo_status=23)
        self.assertEqual(result.returncode, 23)


if __name__ == "__main__":
    unittest.main()
