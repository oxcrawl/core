#!/usr/bin/env python3
"""Check the release worker dependency closure separately from test features."""
import re
import subprocess
import sys

output = subprocess.check_output([
    "cargo", "tree", "--locked", "-p", "crawl4rs-cli", "-e", "normal", "--prefix", "none"
], text=True)
forbidden = {"rusqlite", "libsqlite3-sys", "crawl4rs-cache", "crawl4rs-fetch-tokio", "tokio-postgres"}
found = {line.split()[0] for line in output.splitlines() if re.match(r"[A-Za-z]", line)} & forbidden
if found:
    sys.exit(f"Production worker includes forbidden local/fallback dependencies: {sorted(found)}")
print("Production dependency closure excludes SQLite, local PostgreSQL, disk cache and fallback fetcher. Third-party transport internals are excluded; owned I/O is checked separately.")
