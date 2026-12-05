#!/usr/bin/env python3
"""Exercise the glibc requirement check on small ELF reports."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("check-native-abi.py")
NEEDS = "Version needs section '.gnu.version_r' contains 1 entry:\n"


def entry(name, flags="none"):
    return f"  0x0040:   Name: {name}  Flags: {flags}  Version: 4\n"


class NativeAbi(unittest.TestCase):
    def run_check(self, report, baseline="2.36"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "version-info").write_text(report, encoding="ascii")
            readelf = root / "readelf"
            readelf.write_text('#!/bin/sh\n[ "$LC_ALL" = C ] || exit 2\ncat "$REPORT"\n')
            readelf.chmod(0o700)
            info = root / "build-info.txt"
            info.write_text(f"builder_os: resolute\nbuilder_libc: glibc {baseline}\n")
            env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}", REPORT=str(root / "version-info"))
            return subprocess.run([sys.executable, SCRIPT, root / "worker", info],
                                  env=env, text=True, capture_output=True, check=False)

    def test_only_required_glibc_versions_contribute_to_the_baseline(self):
        report = (
            "Version definition section '.gnu.version_d' contains 1 entry:\n"
            + entry("GLIBC_9.99") + NEEDS + entry("GLIBC_2.9") + entry("GLIBC_2.36")
            + entry("GLIBC_2.39", "WEAK") + entry("GLIBCXX_3.4.32")
        )
        result = self.run_check(report)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "required_glibc: 2.36\n")

    def test_newer_version_fails_with_a_diagnostic(self):
        result = self.run_check(NEEDS + entry("GLIBC_2.38") + entry("GLIBC_2.2.5"))
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertIn("requires glibc 2.38, above build baseline 2.36", result.stderr)

    def test_relr_requires_glibc_2_36_even_with_older_versioned_symbols(self):
        report = NEEDS + entry("GLIBC_ABI_DT_RELR") + entry("GLIBC_2.34")
        self.assertEqual(self.run_check(report, "2.36.0").stdout, "required_glibc: 2.36\n")
        self.assertEqual(self.run_check(report, "2.35").returncode, 1)

    def test_missing_or_unknown_requirements_fail(self):
        for report in (NEEDS + entry("GCC_3.0"), NEEDS + entry("GLIBC_PRIVATE"), ""):
            with self.subTest(report=report):
                self.assertEqual(self.run_check(report).returncode, 1)
        for baseline in ("unknown", "2.36\nbuilder_libc: unknown"):
            with self.subTest(baseline=baseline):
                self.assertEqual(self.run_check(NEEDS + entry("GLIBC_2.34"), baseline).returncode, 1)


if __name__ == "__main__":
    unittest.main()
