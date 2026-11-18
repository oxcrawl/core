#!/usr/bin/env python3
"""Capture the entire reliability corpus without a before/after claim."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

from paired_acquisition import binary_hash, summarize


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--report-only", action="store_true")
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text())
    args.output.mkdir(parents=True, exist_ok=True)
    provenance = {"binary": str(args.binary.resolve()), "binary_sha256": binary_hash(args.binary),
                  "manifest_sha256": hashlib.sha256(args.manifest.read_bytes()).hexdigest(),
                  "modes": ["http", "auto"], "scope": "local acquisition only; not durable regional delivery"}
    stored = args.output / "capture-provenance.json"
    if stored.exists() and json.loads(stored.read_text()) != provenance:
        raise SystemExit("different binary/manifest: use a new output directory")
    stored.write_text(json.dumps(provenance, indent=2))
    try:
        if not args.report_only:
            with (args.output / "capture.log").open("a") as log:
                subprocess.run([str(args.binary.resolve()), str(args.manifest.resolve()),
                                str((args.output / "candidate").resolve()), "all", "http,auto"],
                               stdout=log, stderr=log, check=True, timeout=1800)
    finally:
        report = summarize(manifest, args.output, labels_to_read=("candidate",))
        report["capture_provenance"] = provenance
        report["scope"] = provenance["scope"]
        (args.output / "summary.json").write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
