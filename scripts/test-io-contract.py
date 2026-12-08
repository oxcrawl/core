#!/usr/bin/env python3
"""Scope and regression tests for the core-owned I/O release gate."""
import contextlib
import copy
import importlib.util
import io
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True

spec = importlib.util.spec_from_file_location("io_gate", pathlib.Path(__file__).with_name("check-io-contract.py"))
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)

SITE = "crates/example/src/lib.rs|default-http|let client = AmazonS3Builder::from_env();"


def contract():
    return {
        "schema": 2, "required_backend": "io_uring", "scope": "core_owned_io",
        "external_services": ["S3"], "unmigrated_transports": [],
        "external_dependencies": [{"id": "s3", "library": "object_store",
                                   "reason": "Upstream managed transport",
                                   "source_findings": {SITE: 1}}],
    }


class ScopeTests(unittest.TestCase):
    def run_gate(self, source, baseline, current=None, args=None, previous=None, previous_debt=None):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "scripts").mkdir()
            (root / "scripts/io-contract.json").write_text(json.dumps(current or contract()))
            (root / "scripts/io-debt.json").write_text(json.dumps(baseline))
            path = root / "crates/example/src/lib.rs"
            path.parent.mkdir(parents=True)
            path.write_text("fn example() {\n" + source + "\n}\n")
            output = io.StringIO()
            with patch.object(gate, "ROOT", root), patch("sys.argv", ["check-io-contract.py", *(args or [])]), contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
                if previous is None:
                    result = gate.main()
                else:
                    responses = [subprocess.CompletedProcess([], 0, json.dumps(previous_debt if previous_debt is not None else baseline), ""),
                                 subprocess.CompletedProcess([], 0, json.dumps(previous), "")]
                    with patch.object(gate.subprocess, "run", side_effect=responses):
                        result = gate.main()
            return result, output.getvalue()

    def test_external_only_passes_strict_without_claiming_dependency_compliance(self):
        result, output = self.run_gate("let client = AmazonS3Builder::from_env();", {SITE: 1}, args=["--strict"])
        self.assertEqual(result, 0, output)
        self.assertIn("Third-party I/O is outside the audit scope", output)

    def test_direct_io_still_blocks_even_when_all_findings_are_baselined(self):
        owned = 'crates/example/src/lib.rs|sync-fs|std::fs::write("payload", bytes);'
        result, output = self.run_gate('let client = AmazonS3Builder::from_env();\nstd::fs::write("payload", bytes);', {SITE: 1, owned: 1}, args=["--strict"])
        self.assertEqual(result, 1)
        self.assertIn("1 core-owned source findings", output)

    def test_owned_transport_gap_alone_blocks_strict(self):
        current = contract()
        current["unmigrated_transports"] = ["owned listener"]
        result, output = self.run_gate("", {SITE: 1}, current=current, args=["--strict"])
        self.assertEqual(result, 1)
        self.assertIn("owned listener", output)

    def test_exclusion_cannot_cover_extra_occurrences(self):
        owned, external = gate.classify_findings({SITE: 2}, gate.validate_contract(contract()))
        self.assertEqual(owned, {SITE: 1})
        self.assertEqual(external, {SITE: 1})

    def test_new_source_debt_is_rejected_in_migration_mode(self):
        result, output = self.run_gate('let client = AmazonS3Builder::from_env();\nstd::fs::read("payload");', {SITE: 1})
        self.assertEqual(result, 1)
        self.assertIn("New or changed production I/O debt", output)

    def test_direct_file_payload_syscalls_are_rejected(self):
        for syscall in ("pread", "pwrite64", "splice", "vmsplice", "ftruncate", "fdatasync"):
            with self.subTest(syscall=syscall):
                result, output = self.run_gate(f"libc::{syscall}(fd, bytes);", {SITE: 1})
                self.assertEqual(result, 1)
                self.assertIn("raw-file-payload", output)

    def test_ring_lifecycle_classification_is_exact_and_count_limited(self):
        # Ring start/join no longer uses spawn_blocking; lifecycle map stays empty.
        self.assertEqual(gate.RING_LIFECYCLE, {})
        key = "crates/fetch-uring/src/engine.rs|blocking-io-adapter|spawn_blocking(move || {})"
        other_path = key.replace("crates/fetch-uring/src/engine.rs", "crates/other/src/lib.rs")
        owned, lifecycle = gate.classify_findings({key: 2, other_path: 1}, gate.RING_LIFECYCLE)
        self.assertEqual(lifecycle, {})
        self.assertEqual(owned, {key: 2, other_path: 1})
        recorded = {
            "crates/fetch-uring/src/engine.rs|blocking-io-adapter|legacy_lifecycle": 1,
        }
        owned, lifecycle = gate.classify_findings(
            {"crates/fetch-uring/src/engine.rs|blocking-io-adapter|legacy_lifecycle": 2},
            recorded,
        )
        self.assertEqual(lifecycle, {"crates/fetch-uring/src/engine.rs|blocking-io-adapter|legacy_lifecycle": 1})
        self.assertEqual(owned, {"crates/fetch-uring/src/engine.rs|blocking-io-adapter|legacy_lifecycle": 1})

    def test_external_declaration_cannot_create_a_new_baseline_allowance(self):
        result, output = self.run_gate("let client = AmazonS3Builder::from_env();", {})
        self.assertEqual(result, 1)
        self.assertIn("existing recorded call sites", output)

    def test_relocated_call_site_keeps_the_same_allowance(self):
        moved = SITE.replace("lib.rs", "moved.rs")
        self.assertEqual(gate.allowance_increases({moved: 1}, {SITE: 1}), {})
        self.assertEqual(
            gate.allowance_increases({SITE: 1, moved: 1}, {SITE: 1}),
            {moved: 1},
        )

    def test_net_new_allowance_is_still_refused(self):
        extra = "crates/example/src/lib.rs|sync-fs|std::fs::read(path);"
        result, output = self.run_gate(
            "let client = AmazonS3Builder::from_env();",
            {SITE: 1, extra: 1},
            args=["--baseline-ref", "c" * 40],
            previous=contract(),
            previous_debt={SITE: 1},
        )
        self.assertEqual(result, 1)
        self.assertIn("Refusing to increase the migration allowance", output)

    def test_external_source_exclusions_cannot_expand_against_previous_scope(self):
        previous = contract()
        previous["external_dependencies"] = []
        result, output = self.run_gate("let client = AmazonS3Builder::from_env();", {SITE: 1}, args=["--baseline-ref", "a" * 40], previous=previous)
        self.assertEqual(result, 1)
        self.assertIn("Refusing to expand external dependency exclusions", output)

    def test_explicit_schema_one_to_two_scope_migration(self):
        result, output = self.run_gate("let client = AmazonS3Builder::from_env();", {SITE: 1}, args=["--baseline-ref", "a" * 40], previous={"schema": 1})
        self.assertEqual(result, 0, output)
        self.assertIn("review the recorded integration call sites", output)

    def test_invalid_contracts_fail_closed(self):
        cases = []
        for name, value in [("schema", 1), ("scope", "all_io"), ("required_backend", "tokio"), ("external_dependencies", None), ("unmigrated_transports", [None])]:
            current = contract()
            current[name] = value
            cases.append(current)
        for key, value in [("crates/owned.rs|tokio-net|tokio::net::TcpListener::bind(addr)", 1),
                           ("crates/owned.rs|system-dns|host.to_socket_addrs()", 1),
                           ("crates/owned.rs|sync-fs|std::fs::read(path)", 1),
                           (SITE, 0), (SITE, True), (SITE, 1.5)]:
            current = contract()
            current["external_dependencies"][0]["source_findings"] = {key: value}
            cases.append(current)
        current = contract()
        current["external_dependencies"].append(copy.deepcopy(current["external_dependencies"][0]))
        cases.append(current)
        for current in cases:
            with self.subTest(current=current), self.assertRaises((ValueError, TypeError)):
                gate.validate_contract(current)

    def test_classification_reports_keep_raw_source_findings_visible(self):
        for args, field in [(["--report"], SITE), (["--classified-report"], "excluded_dependency_findings")]:
            result, output = self.run_gate("let client = AmazonS3Builder::from_env();", {SITE: 1}, args=args)
            self.assertEqual(result, 0, output)
            self.assertIn(field, json.loads(output))

    def test_repository_contract_does_not_exclude_owned_operations(self):
        root = pathlib.Path(__file__).resolve().parents[1]
        current = json.loads((root / "scripts/io-contract.json").read_text())
        exclusions = gate.validate_contract(current)
        baseline = json.loads((root / "scripts/io-debt.json").read_text())
        self.assertTrue(exclusions)
        for key, count in exclusions.items():
            self.assertLessEqual(count, baseline.get(key, 0))
        self.assertEqual(sum(exclusions.values()), 6)


if __name__ == "__main__":
    unittest.main()
