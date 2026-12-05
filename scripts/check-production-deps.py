#!/usr/bin/env python3
"""Check release worker dependencies and report Cargo license declarations."""
import argparse
import json
import os.path
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKER = "crawl4rs-cli"
LICENSE_FILES = {
    ("NATIVE_CRYPTO_LICENSES.txt", "LICENSE"): {"aws-lc-rs", "aws-lc-sys", "ring"},
    ("SUPPLEMENTAL_DEPENDENCY_LICENSES.txt", "LICENSE"): {
        "alloc-stdlib", "async-stream", "async-stream-impl", "base64-simd",
        "brotli-decompressor", "pdftotext-rs", "prost", "selectors", "vsimd",
    },
    ("SUPPLEMENTAL_DEPENDENCY_LICENSES.txt", "Adobe glyph lists"): {"pdftotext-rs"},
    ("SUPPLEMENTAL_DEPENDENCY_LICENSES.txt", "Adobe CMap resources"): {"pdftotext-rs"},
    ("SUPPLEMENTAL_DEPENDENCY_LICENSES.txt", "Adobe Zapf Dingbats character codes"): {"pdftotext-rs"},
}
LICENSE_SOURCES = {"pdftotext-rs": "path:third_party/pdftotext-rs"}
FORBIDDEN = {
    "rusqlite",
    "libsqlite3-sys",
    "crawl4rs-cache",
    "crawl4rs-fetch-tokio",
    "tokio-postgres",
}


def package_row(line, tree_root):
    package, separator, license_expression = line.partition("\t")
    fields = package.removesuffix(" (proc-macro)").split(maxsplit=2)
    if not separator or len(fields) < 2 or fields[1] == "v" or not fields[1].startswith("v"):
        raise ValueError("Could not read package and license data from Cargo.")
    name, version = fields[:2]
    source = "crates.io"
    if len(fields) == 3:
        label = fields[2]
        if len(label) < 3 or not (label.startswith("(") and label.endswith(")")):
            raise ValueError("Could not read package source from Cargo.")
        source = label[1:-1]
        if os.path.isabs(source):
            source = f"path:{os.path.relpath(source, tree_root)}"
    license_expression = license_expression.removesuffix("(*)").strip()
    return name, version[1:], source, license_expression


def check_license_notices(packages, filename, section, covered):
    required = sorted((name, version, source) for name, version, source, _ in packages
                      if name in covered)
    if not required:
        return

    headers = set((ROOT / filename).read_text(encoding="utf-8").splitlines())
    missing = [
        f"{name} {version} ({source})" for name, version, source in required
        if source != LICENSE_SOURCES.get(name, "crates.io") or f"----- {name} {version} / {section} -----" not in headers
    ]
    if missing:
        raise ValueError(f"{filename} needs {section} notices for {', '.join(missing)}.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    inventory = parser.add_mutually_exclusive_group()
    inventory.add_argument(
        "--license-inventory",
        action="store_true",
        help="emit license declarations for the release worker's normal and build dependencies",
    )
    inventory.add_argument(
        "--workspace-license-inventory",
        action="store_true",
        help="emit license declarations for all workspace features, targets, and dependency kinds",
    )
    parser.add_argument(
        "--tree-file",
        type=Path,
        help="read the production Cargo tree captured by the release builder",
    )
    parser.add_argument(
        "--tree-root", type=Path,
        help="workspace directory used when capturing --tree-file, defaults to this checkout",
    )
    args = parser.parse_args()
    if args.tree_file is not None and not args.license_inventory:
        parser.error("--tree-file requires --license-inventory")
    if args.tree_root is not None and (args.tree_file is None or not args.tree_root.is_absolute()):
        parser.error("--tree-root requires --tree-file and an absolute workspace directory")

    scope = (
        ["--workspace", "--all-features", "--target", "all", "--edges", "normal,build,dev"]
        if args.workspace_license_inventory
        else ["--package", WORKER, "--edges", "normal,build"]
    )
    try:
        if args.tree_file is not None:
            output = args.tree_file.read_text(encoding="utf-8")
        else:
            output = subprocess.check_output(
                [
                    "cargo", "tree", "--locked", *scope, "--prefix", "none", "--color", "never",
                    "--format", "{p}\t{l}",
                ],
                cwd=ROOT,
                text=True,
            )
    except (OSError, UnicodeError, subprocess.CalledProcessError) as error:
        description = "workspace" if args.workspace_license_inventory else "production worker"
        print(f"Could not resolve {description} dependencies: {error}", file=sys.stderr)
        return 1

    try:
        # Cargo separates workspace roots with blank lines.
        packages = {package_row(line, args.tree_root or ROOT) for line in output.splitlines() if line}
    except ValueError as error:
        print(error, file=sys.stderr)
        return 1

    if not packages:
        print("Cargo did not report any dependencies.", file=sys.stderr)
        return 1
    if not args.workspace_license_inventory:
        names = {name for name, _, _, _ in packages}
        if WORKER not in names:
            print("Cargo did not report the production worker dependency tree.", file=sys.stderr)
            return 1
        forbidden = sorted(names & FORBIDDEN)
        if forbidden:
            print(
                f"Production worker includes forbidden dependencies: {', '.join(forbidden)}",
                file=sys.stderr,
            )
            return 1

        try:
            for (filename, section), covered in LICENSE_FILES.items():
                check_license_notices(packages, filename, section, covered)
        except (OSError, ValueError) as error:
            print(error, file=sys.stderr)
            return 1

    if args.license_inventory or args.workspace_license_inventory:
        print(json.dumps([
            {"package": name, "version": version, "source": source, "license": license_expression or None}
            for name, version, source, license_expression in sorted(packages)
        ], indent=2))
    else:
        print(
            "Production worker normal and build dependencies exclude SQLite, "
            "local PostgreSQL, disk cache and fallback fetcher."
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
