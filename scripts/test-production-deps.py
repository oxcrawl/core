#!/usr/bin/env python3
"""Exercise the dependency gate against small, offline Cargo workspaces."""
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class ProductionDependencies(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        scripts = self.root / "scripts"
        scripts.mkdir()
        self.gate = scripts / "check-production-deps.py"
        shutil.copyfile(Path(__file__).with_name(self.gate.name), self.gate)
        toolchain = Path(__file__).resolve().parents[1] / "rust-toolchain.toml"
        shutil.copyfile(toolchain, self.root / toolchain.name)
        self.env = {**os.environ, "CARGO_NET_OFFLINE": "true"}

    def package(self, name, manifest=""):
        package = self.root if name == "crawl4rs-cli" else self.root / name
        source = package / "src"
        source.mkdir(parents=True)
        (source / "lib.rs").touch()
        (package / "Cargo.toml").write_text(
            f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2024"\n'
            + manifest,
            encoding="utf-8",
        )
        return package

    def run_gate(self, *, locked=True):
        if locked:
            subprocess.run(
                ["cargo", "generate-lockfile", "--offline", "--quiet"],
                cwd=self.root,
                env=self.env,
                check=True,
            )
        # The gate should find the release manifest even from another directory.
        return subprocess.run(
            [sys.executable, self.gate],
            cwd=self.gate.parent,
            env=self.env,
            text=True,
            capture_output=True,
            check=False,
        )

    def test_rejects_normal_and_transitive_build_dependencies_by_package_name(self):
        self.package("crawl4rs-cli", """
[dependencies]
derive-helper = { path = "derive-helper" }
renamed-cache = { package = "crawl4rs-cache", path = "crawl4rs-cache" }
""")
        macro = self.package("derive-helper", """
[lib]
proc-macro = true

[build-dependencies]
libsqlite3-sys = { path = "../libsqlite3-sys" }
""")
        (macro / "build.rs").write_text("fn main() {}\n", encoding="utf-8")
        self.package("libsqlite3-sys")
        self.package("crawl4rs-cache")

        result = self.run_gate()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("crawl4rs-cache, libsqlite3-sys", result.stderr)

    def test_permits_test_fixtures_and_matches_package_names_exactly(self):
        self.package("crawl4rs-cli", """
[dependencies]
rusqlite-fixture = { path = "rusqlite-fixture" }
backend = { path = "backend" }

[dev-dependencies]
backend = { path = "backend", features = ["local"] }
""")
        self.package("rusqlite-fixture")
        self.package("backend", """
[features]
local = ["dep:tokio-postgres"]

[dependencies]
tokio-postgres = { path = "../tokio-postgres", optional = true }
""")
        self.package("tokio-postgres")

        result = self.run_gate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("normal and build dependencies", result.stdout)

    def test_requires_a_locked_dependency_tree(self):
        self.package("crawl4rs-cli")

        result = self.run_gate(locked=False)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Could not resolve production worker dependencies", result.stderr)
        self.assertEqual(result.stdout, "")


if __name__ == "__main__":
    unittest.main()
