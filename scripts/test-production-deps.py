#!/usr/bin/env python3
"""Exercise the dependency gate against small, offline Cargo workspaces."""
import json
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

    def run_gate(self, *options, locked=True):
        if locked:
            subprocess.run(
                ["cargo", "generate-lockfile", "--offline", "--quiet"],
                cwd=self.root,
                env=self.env,
                check=True,
            )
        # The gate should find the release manifest even from another directory.
        return subprocess.run(
            [sys.executable, self.gate, *options],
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

    def test_license_inventory_is_stable_and_keeps_manifest_declarations(self):
        self.package("crawl4rs-cli", """
license = "UNLICENSED"

[dependencies]
normal-lib = { path = "normal-lib" }

[build-dependencies]
build-lib = { path = "build-lib" }

[dev-dependencies]
test-lib = { path = "test-lib" }
""")
        self.package("normal-lib", """
license = "MIT OR Apache-2.0"

[dependencies]
build-lib = { path = "../build-lib" }
""")
        self.package("build-lib")
        self.package("test-lib", 'license = "MIT"\n')
        result = self.run_gate("--license-inventory")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), [
            {"package": "build-lib", "version": "0.1.0", "source": "path:build-lib", "license": None},
            {"package": "crawl4rs-cli", "version": "0.1.0", "source": "path:.", "license": "UNLICENSED"},
            {"package": "normal-lib", "version": "0.1.0", "source": "path:normal-lib", "license": "MIT OR Apache-2.0"},
        ])

    def test_captured_production_tree_uses_the_same_gate_as_live_resolution(self):
        self.package("crawl4rs-cli", 'license = "UNLICENSED"\n')
        captured = self.root / "production-dependencies.tsv"
        captured.write_text("crawl4rs-cli v0.1.0 (/src)\tUNLICENSED\n", encoding="utf-8")

        resolved = self.run_gate("--license-inventory")
        from_builder = self.run_gate(
            "--license-inventory", "--tree-file", captured, "--tree-root", "/src", locked=False,
        )
        self.assertEqual(from_builder.returncode, 0, from_builder.stderr)
        self.assertEqual(from_builder.stdout, resolved.stdout)

        with captured.open("a", encoding="utf-8") as tree:
            tree.write("tokio-postgres v0.7.0\tMIT\n")
        forbidden = self.run_gate("--license-inventory", "--tree-file", captured, locked=False)
        self.assertEqual(forbidden.returncode, 1)
        self.assertIn("forbidden dependencies: tokio-postgres", forbidden.stderr)
        self.assertEqual(forbidden.stdout, "")

    def test_captured_native_crypto_version_requires_matching_notices(self):
        captured = self.root / "production-dependencies.tsv"
        captured.write_text(
            "crawl4rs-cli v0.1.0 (/src)\tAGPL-3.0-only\nring v0.17.14\tISC\n",
            encoding="utf-8",
        )
        notices = self.root / "NATIVE_CRYPTO_LICENSES.txt"
        notices.write_text("----- ring 0.17.13 / LICENSE -----\nOld license\n", encoding="utf-8")
        options = ("--license-inventory", "--tree-file", captured, "--tree-root", "/src")
        stale = self.run_gate(*options, locked=False)
        self.assertEqual(stale.returncode, 1)
        self.assertIn("ring 0.17.14 (crates.io)", stale.stderr)
        self.assertEqual(stale.stdout, "")

        notices.write_text("----- ring 0.17.14 / LICENSE -----\nLicense fixture\n", encoding="utf-8")
        current = self.run_gate(*options, locked=False)
        self.assertEqual(current.returncode, 0, current.stderr)

    def test_captured_dependency_versions_require_each_supplemental_notice(self):
        captured = self.root / "production-dependencies.tsv"
        captured.write_text(
            "crawl4rs-cli v0.1.0 (/src)\tAGPL-3.0-only\n"
            "alloc-stdlib v0.2.4\tBSD-3-Clause\nalloc-stdlib v0.3.0\tBSD-3-Clause\n"
            "pdf-extract v0.12.1\tMIT\n",
            encoding="utf-8",
        )
        notices = self.root / "SUPPLEMENTAL_DEPENDENCY_LICENSES.txt"
        notices.write_text("----- alloc-stdlib 0.2.4 / LICENSE -----\nLicense fixture\n", encoding="utf-8")
        options = ("--license-inventory", "--tree-file", captured, "--tree-root", "/src")
        missing = self.run_gate(*options, locked=False)
        self.assertEqual(missing.returncode, 1)
        self.assertIn("alloc-stdlib 0.3.0 (crates.io)", missing.stderr)
        self.assertEqual(missing.stdout, "")

        with notices.open("a", encoding="utf-8") as file:
            file.write("----- alloc-stdlib 0.3.0 / LICENSE -----\nLicense fixture\n")
            file.write("----- pdf-extract 0.12.1 / LICENSE -----\nLicense fixture\n")
        missing_data_notice = self.run_gate(*options, locked=False)
        self.assertEqual(missing_data_notice.returncode, 1)
        self.assertIn("needs Adobe Glyph List notices for pdf-extract 0.12.1", missing_data_notice.stderr)

        with notices.open("a", encoding="utf-8") as file:
            file.write("----- pdf-extract 0.12.1 / Adobe Glyph List -----\nData license fixture\n")
        missing_pdfbox_notice = self.run_gate(*options, locked=False)
        self.assertEqual(missing_pdfbox_notice.returncode, 1)
        self.assertIn("needs Apache PDFBox glyph mappings notices for pdf-extract 0.12.1",
                      missing_pdfbox_notice.stderr)

        with notices.open("a", encoding="utf-8") as file:
            file.write("----- pdf-extract 0.12.1 / Apache PDFBox glyph mappings -----\nData license fixture\n")
        complete = self.run_gate(*options, locked=False)
        self.assertEqual(complete.returncode, 0, complete.stderr)

    def test_inventory_keeps_a_path_and_git_dependency_with_the_same_name_and_version(self):
        self.env["CARGO_HOME"] = str(self.root / "cargo-home")
        local = self.package("shared-name", 'license = "MIT"\n')
        remote = self.root / "git-source"
        shutil.copytree(local, remote)
        subprocess.run(["git", "init", "--quiet"], cwd=remote, check=True)
        subprocess.run(["git", "add", "Cargo.toml", "src"], cwd=remote, check=True)
        subprocess.run([
            "git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
            "-c", "commit.gpgsign=false", "commit", "--quiet", "-m", "fixture",
        ], cwd=remote, check=True)
        self.package("crawl4rs-cli", f'''
[dependencies]
local-copy = {{ package = "shared-name", path = "shared-name" }}
git-copy = {{ package = "shared-name", git = "{remote.as_uri()}" }}
''')
        subprocess.run(["cargo", "generate-lockfile", "--quiet"], cwd=self.root,
                       env=self.env | {"CARGO_NET_OFFLINE": "false"}, check=True)
        for scope in ("--license-inventory", "--workspace-license-inventory"):
            with self.subTest(scope=scope):
                result = self.run_gate(scope, locked=False)
                self.assertEqual(result.returncode, 0, result.stderr)
                rows = [row for row in json.loads(result.stdout) if row["package"] == "shared-name"]
                self.assertEqual(len(rows), 2)
                self.assertTrue(all(row["version"] == "0.1.0" and row["license"] == "MIT" for row in rows))
                self.assertIn("path:shared-name", {row["source"] for row in rows})
                self.assertTrue(any(row["source"].startswith(remote.as_uri() + "#") for row in rows))

    def test_workspace_inventory_covers_optional_dev_and_off_target_dependencies(self):
        self.package("crawl4rs-cli", """
[workspace]
members = ["workspace-only"]
exclude = ["tokio-postgres", "dev-fixture", "windows-fixture"]
resolver = "2"

[dependencies]
tokio-postgres = { path = "tokio-postgres", optional = true }

[dev-dependencies]
dev-fixture = { path = "dev-fixture" }

[target.'cfg(target_os = "windows")'.dependencies]
windows-fixture = { path = "windows-fixture" }
""")
        self.package("tokio-postgres", 'license = "MIT"\n')
        self.package("dev-fixture")
        self.package("windows-fixture", 'license = "BSD-3-Clause"\n')
        self.package("workspace-only", 'license = "Apache-2.0"\n')

        production = self.run_gate("--license-inventory")
        self.assertEqual(production.returncode, 0, production.stderr)
        self.assertEqual(
            [row["package"] for row in json.loads(production.stdout)],
            ["crawl4rs-cli"],
        )
        workspace = self.run_gate("--workspace-license-inventory")
        self.assertEqual(workspace.returncode, 0, workspace.stderr)
        self.assertEqual(
            {row["package"]: row["license"] for row in json.loads(workspace.stdout)},
            {
                "crawl4rs-cli": None,
                "dev-fixture": None,
                "tokio-postgres": "MIT",
                "windows-fixture": "BSD-3-Clause",
                "workspace-only": "Apache-2.0",
            },
        )


if __name__ == "__main__":
    unittest.main()
