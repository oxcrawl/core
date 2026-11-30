#!/usr/bin/env python3
"""Check the release worker's normal and build dependencies."""
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKER = "crawl4rs-cli"
FORBIDDEN = {
    "rusqlite",
    "libsqlite3-sys",
    "crawl4rs-cache",
    "crawl4rs-fetch-tokio",
    "tokio-postgres",
}


def main():
    try:
        output = subprocess.check_output(
            [
                "cargo", "tree", "--locked", "--package", WORKER,
                "--edges", "normal,build", "--prefix", "none", "--color", "never",
            ],
            cwd=ROOT,
            text=True,
        )
    except (OSError, subprocess.CalledProcessError) as error:
        print(f"Could not resolve production worker dependencies: {error}", file=sys.stderr)
        return 1

    packages = {line.split()[0] for line in output.splitlines() if line.strip()}
    if WORKER not in packages:
        print("Cargo did not report the production worker dependency tree.", file=sys.stderr)
        return 1
    forbidden = sorted(packages & FORBIDDEN)
    if forbidden:
        print(
            f"Production worker includes forbidden dependencies: {', '.join(forbidden)}",
            file=sys.stderr,
        )
        return 1

    print(
        "Production worker normal and build dependencies exclude SQLite, "
        "local PostgreSQL, disk cache and fallback fetcher."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
