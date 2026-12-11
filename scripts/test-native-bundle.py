#!/usr/bin/env python3
"""Exercise the bundle format and verification command without release credentials."""

import hashlib
import io
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("native-bundle.py")
COMMIT = "a" * 40
SOURCE_MEMBERS = {
    "Cargo.lock": b"version = 4\n",
    "commit": f"{COMMIT}\n".encode("ascii"),
    "LICENSE": b"Apache-2.0 license text fixture\n",
    "THIRD_PARTY_NOTICES.md": b"# Fixture notices\n",
    "NATIVE_CRYPTO_LICENSES.txt": b"Native crypto license fixture\n",
    "SUPPLEMENTAL_DEPENDENCY_LICENSES.txt": b"Supplemental license fixture\n",
}


def source_archive(entries):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for name, content in entries:
            member = tarfile.TarInfo(f"core-source/{name}")
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
    return buffer.getvalue()


MEMBERS = {
    "oxcrawl-worker": b"a binary fixture\x00\x01",
    "Cargo.lock": SOURCE_MEMBERS["Cargo.lock"],
    "production-licenses.json": b"[]\n",
    "commit": SOURCE_MEMBERS["commit"],
    "build-info.txt": b"builder_os: resolute\n",
    **{name: SOURCE_MEMBERS[name] for name in (
        "LICENSE", "THIRD_PARTY_NOTICES.md", "NATIVE_CRYPTO_LICENSES.txt",
        "SUPPLEMENTAL_DEPENDENCY_LICENSES.txt",
    )},
    "core-source.tar.gz": source_archive(SOURCE_MEMBERS.items()),
}


class NativeBundle(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.manifest = self.root / "SHA256SUMS"
        for name, content in MEMBERS.items():
            (self.root / name).write_bytes(content)
        self.run_command("write")

    def run_command(self, action, commit=COMMIT, status=0):
        result = subprocess.run([sys.executable, SCRIPT, action, self.root, commit],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, status, result.stderr)
        return result

    def test_round_trip_writes_canonical_manifest_and_binary_digest(self):
        expected = "".join(f"{hashlib.sha256(content).hexdigest()}  {name}\n"
                           for name, content in MEMBERS.items())
        self.assertEqual(self.manifest.read_bytes(), expected.encode("ascii"))
        self.assertEqual(self.run_command("verify").stdout, expected.split()[0] + "\n")

    def test_changed_or_missing_members_fail_verification(self):
        for name, original in MEMBERS.items():
            with self.subTest(member=name):
                path = self.root / name
                path.write_bytes(original + b"changed")
                result = self.run_command("verify", status=1)
                self.assertEqual(result.stdout, "")
                self.assertIn(name, result.stderr)
                path.unlink()
                self.assertIn(name, self.run_command("verify", status=1).stderr)
                path.write_bytes(original)

    def test_rejects_mismatched_expected_commit_and_noncanonical_entries(self):
        self.assertIn("commit", self.run_command("verify", "b" * 40, status=1).stderr)
        original = self.manifest.read_bytes()
        for modified in (original.replace(b"Cargo.lock", b"../Cargo.lock"),
                         original + original.splitlines(keepends=True)[0]):
            self.manifest.write_bytes(modified)
            self.run_command("verify", status=1)

    def test_failed_generation_preserves_the_manifest_and_rejects_a_symlink(self):
        original = self.manifest.read_bytes()
        lockfile = self.root / "Cargo.lock"
        lockfile.unlink()
        lockfile.symlink_to("production-licenses.json")
        self.assertIn("Cargo.lock", self.run_command("verify", status=1).stderr)
        self.run_command("write", status=1)
        self.assertEqual(self.manifest.read_bytes(), original)

    def test_rejects_inconsistent_source_archive_even_with_matching_hashes(self):
        archive = self.root / "core-source.tar.gz"
        original_manifest = self.manifest.read_bytes()
        original_digest = hashlib.sha256(MEMBERS[archive.name]).hexdigest()
        entries = list(SOURCE_MEMBERS.items())
        mismatched = {**SOURCE_MEMBERS, "commit": b"b" * 40 + b"\n"}
        missing = dict(SOURCE_MEMBERS)
        del missing["LICENSE"]
        cases = (
            (source_archive(mismatched.items()), "commit"),
            (source_archive(missing.items()), "LICENSE"),
            (source_archive([*entries, ("Cargo.lock", SOURCE_MEMBERS["Cargo.lock"])]),
             "Duplicate source archive entry"),
            (b"not an archive", "gzip"),
        )
        for content, error in cases:
            with self.subTest(error=error):
                archive.write_bytes(content)
                self.manifest.write_bytes(original_manifest)
                self.assertIn(error, self.run_command("write", status=1).stderr)
                self.assertEqual(self.manifest.read_bytes(), original_manifest)
                self.manifest.write_bytes(original_manifest.replace(
                    original_digest.encode("ascii"),
                    hashlib.sha256(content).hexdigest().encode("ascii"),
                ))
                self.assertIn(error, self.run_command("verify", status=1).stderr)


if __name__ == "__main__":
    unittest.main()
