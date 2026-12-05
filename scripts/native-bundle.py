#!/usr/bin/env python3
"""Write or verify the checksum manifest for a native Core bundle."""

import argparse
import hashlib
from pathlib import Path
import re
import sys
import tarfile
from tempfile import NamedTemporaryFile

MEMBERS = (
    "oxcrawl-worker",
    "Cargo.lock",
    "production-licenses.json",
    "commit",
    "build-info.txt",
    "LICENSE",
    "THIRD_PARTY_NOTICES.md",
    "NATIVE_CRYPTO_LICENSES.txt",
    "SUPPLEMENTAL_DEPENDENCY_LICENSES.txt",
    "core-source.tar.gz",
)
MANIFEST = "SHA256SUMS"
COMMIT = re.compile(r"[0-9a-f]{40}")
SOURCE_MEMBERS = (
    "commit",
    "Cargo.lock",
    "LICENSE",
    "THIRD_PARTY_NOTICES.md",
    "NATIVE_CRYPTO_LICENSES.txt",
    "SUPPLEMENTAL_DEPENDENCY_LICENSES.txt",
)


def regular_file(bundle, name):
    path = bundle / name
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Expected a regular file named {name}")
    return path


def checksums(bundle):
    records = []
    for name in MEMBERS:
        digest = hashlib.sha256()
        with regular_file(bundle, name).open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        records.append(f"{digest.hexdigest()}  {name}\n".encode("ascii"))
    return records


def check_commit(bundle, expected):
    with regular_file(bundle, "commit").open("rb") as stream:
        actual = stream.read(42)
    if actual != expected.encode("ascii") + b"\n":
        raise ValueError("Bundle commit does not match the expected commit")


def check_source_archive(bundle):
    remaining = {f"core-source/{name}": name for name in SOURCE_MEMBERS}
    seen = set()
    with tarfile.open(regular_file(bundle, "core-source.tar.gz"), "r|gz") as archive:
        for member in archive:
            if member.name in seen:
                raise ValueError(f"Duplicate source archive entry: {member.name}")
            name = remaining.pop(member.name, None)
            if name is None:
                continue
            seen.add(member.name)
            with regular_file(bundle, name).open("rb") as bundled:
                if not member.isfile() or member.size != bundled.seek(0, 2):
                    raise ValueError(f"Source archive entry does not match {name}")
                bundled.seek(0)
                with archive.extractfile(member) as archived:
                    for block in iter(lambda: bundled.read(1024 * 1024), b""):
                        if archived.read(len(block)) != block:
                            raise ValueError(f"Source archive entry does not match {name}")
    if remaining:
        raise ValueError(f"Missing source archive entries: {', '.join(remaining)}")


def write_manifest(bundle, expected):
    check_commit(bundle, expected)
    manifest = b"".join(checksums(bundle))
    check_source_archive(bundle)
    with NamedTemporaryFile(dir=bundle, prefix=f".{MANIFEST}.", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(manifest)
            stream.close()
            temporary.replace(bundle / MANIFEST)
        finally:
            temporary.unlink(missing_ok=True)


def verify(bundle, expected):
    check_commit(bundle, expected)
    records = checksums(bundle)
    with regular_file(bundle, MANIFEST).open("rb") as stream:
        for name, record in zip(MEMBERS, records):
            if stream.read(len(record)) != record:
                raise ValueError(f"Checksum or manifest entry mismatch for {name}")
        if stream.read(1):
            raise ValueError(f"Unexpected entries in {MANIFEST}")
    check_source_archive(bundle)
    return records[0][:64].decode("ascii")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("write", "verify"))
    parser.add_argument("bundle", type=Path)
    parser.add_argument("commit", help="expected full Git commit from the build record")
    args = parser.parse_args()
    if not COMMIT.fullmatch(args.commit):
        parser.error("expected a full lowercase Git commit SHA")
    try:
        if args.action == "write":
            write_manifest(args.bundle, args.commit)
        else:
            print(verify(args.bundle, args.commit))
    except (OSError, EOFError, ValueError, tarfile.TarError) as error:
        print(f"Native bundle check failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
