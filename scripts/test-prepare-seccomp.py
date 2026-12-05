#!/usr/bin/env python3
"""Verify that preparing a fixture seccomp profile preserves its scope."""

import json
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("prepare-seccomp.py")
BASELINE = {
    "defaultAction": "SCMP_ACT_ERRNO",
    "defaultErrnoRet": 38,
    "architectures": ["SCMP_ARCH_X86_64"],
    "syscalls": [
        {"names": ["read", "write"], "action": "SCMP_ACT_ALLOW"},
        {"names": ["ptrace", "io_uring_setup"], "action": "SCMP_ACT_ERRNO", "errnoRet": 1},
        {"names": ["io_uring_enter", "io_uring_register"], "action": "SCMP_ACT_ERRNO"},
    ],
}


class PrepareSeccomp(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.baseline = Path(directory.name) / "baseline.json"
        self.output = Path(directory.name) / "seccomp.json"
        self.baseline.write_text(json.dumps(BASELINE), encoding="utf-8")

    def prepare(self):
        return subprocess.run(
            [sys.executable, SCRIPT, "--baseline", self.baseline, "--output", self.output],
            capture_output=True, text=True,
        )

    def test_only_the_ring_rules_change(self):
        original = self.baseline.read_bytes()
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = {
            **BASELINE,
            "syscalls": [
                BASELINE["syscalls"][0],
                {"names": ["ptrace"], "action": "SCMP_ACT_ERRNO", "errnoRet": 1},
                {
                    "names": ["io_uring_enter", "io_uring_register", "io_uring_setup"],
                    "action": "SCMP_ACT_ALLOW",
                    "args": [],
                },
            ],
        }
        self.assertEqual(json.loads(self.output.read_text(encoding="utf-8")), expected)
        self.assertEqual(self.baseline.read_bytes(), original)
        self.assertEqual(stat.S_IMODE(self.output.stat().st_mode), 0o600)

    def test_allow_default_and_invalid_profiles_fail_without_an_output(self):
        for profile in [None, {}, {**BASELINE, "defaultAction": "SCMP_ACT_ALLOW"}]:
            with self.subTest(profile=profile):
                self.baseline.write_text(json.dumps(profile), encoding="utf-8")
                self.assertNotEqual(self.prepare().returncode, 0)
                self.assertFalse(self.output.exists())

    def test_existing_output_is_preserved(self):
        self.output.write_bytes(b"reviewed profile")
        self.assertNotEqual(self.prepare().returncode, 0)
        self.assertEqual(self.output.read_bytes(), b"reviewed profile")


if __name__ == "__main__":
    unittest.main()
