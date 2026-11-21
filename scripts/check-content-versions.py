#!/usr/bin/env python3
"""Count versions matching one tenant's legacy content-key formats in S3."""

import argparse
import json
import os
import re
import subprocess
import sys


PAGE_SIZE = 200
MAX_PAGES = 100
KEY_SUFFIX = re.compile(r"[0-9a-f]{16}")


def list_page(bucket, region, owner, prefix, markers):
    command = [
        "aws", "s3api", "list-object-versions",
        "--bucket", bucket, "--region", region, "--expected-bucket-owner", owner,
        "--prefix", prefix, "--max-keys", str(PAGE_SIZE),
        "--no-paginate", "--no-cli-pager", "--no-cli-auto-prompt", "--output", "json",
    ]
    if markers is not None:
        key, version = markers
        command.extend((f"--key-marker={key}", f"--version-id-marker={version}"))
    try:
        response = subprocess.run(
            command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            check=True, timeout=30,
            env={**os.environ, "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true"},
        )
        return json.loads(response.stdout)
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        raise ValueError("AWS CLI could not list content versions") from exc


def count_versions(read_page, prefix, max_pages):
    counts = {
        "current_versions": 0,
        "noncurrent_versions": 0,
        "current_delete_markers": 0,
        "noncurrent_delete_markers": 0,
        "other_entries_with_prefix": 0,
    }
    markers = None
    seen_markers = set()
    for _ in range(max_pages):
        page = read_page(prefix, markers)
        if not isinstance(page, dict) or type(page.get("IsTruncated")) is not bool:
            raise ValueError("AWS returned an invalid version listing")
        for field, current, noncurrent in (
            ("Versions", "current_versions", "noncurrent_versions"),
            ("DeleteMarkers", "current_delete_markers", "noncurrent_delete_markers"),
        ):
            entries = page.get(field, [])
            if not isinstance(entries, list) or len(entries) > PAGE_SIZE:
                raise ValueError("AWS returned invalid version entries")
            for entry in entries:
                if not isinstance(entry, dict):
                    raise ValueError("AWS returned an invalid version entry")
                key = entry.get("Key")
                is_latest = entry.get("IsLatest")
                if not isinstance(key, str) or not key.startswith(prefix) or type(is_latest) is not bool:
                    raise ValueError("AWS returned an invalid key or version status")
                if KEY_SUFFIX.fullmatch(key[len(prefix):]):
                    counts[current if is_latest else noncurrent] += 1
                else:
                    counts["other_entries_with_prefix"] += 1
        if not page["IsTruncated"]:
            return {**counts, "complete": True}
        key_marker = page.get("NextKeyMarker")
        version_marker = page.get("NextVersionIdMarker")
        if (not isinstance(key_marker, str) or not key_marker.startswith(prefix)
                or not isinstance(version_marker, str) or not version_marker):
            raise ValueError("AWS omitted a continuation marker")
        markers = (key_marker, version_marker)
        if markers in seen_markers:
            raise ValueError("AWS repeated a continuation marker")
        seen_markers.add(markers)
    return {**counts, "complete": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", required=True, help="dedicated regional content bucket")
    parser.add_argument("--region", required=True)
    parser.add_argument("--expected-owner", required=True, help="12-digit AWS account ID")
    parser.add_argument("--tenant-hash", required=True, help="16 lowercase hex characters")
    parser.add_argument("--max-pages", type=int, choices=range(1, MAX_PAGES + 1),
                        metavar=f"1..{MAX_PAGES}", default=10, help="page budget per key format")
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]{12}", args.expected_owner):
        parser.error("expected owner must be a 12-digit AWS account ID")
    if not KEY_SUFFIX.fullmatch(args.tenant_hash):
        parser.error("tenant hash must be 16 lowercase hex characters")

    def read_page(prefix, markers):
        return list_page(args.bucket, args.region, args.expected_owner, prefix, markers)

    try:
        report = {
            "artifact_candidates": count_versions(read_page, f"{args.tenant_hash}.", args.max_pages),
            "change_snapshot_candidates": count_versions(read_page, f"chg{args.tenant_hash}", args.max_pages),
        }
    except ValueError as exc:
        print(f"Content inventory unavailable: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2))
    return 0 if all(group["complete"] for group in report.values()) else 2


if __name__ == "__main__":
    sys.exit(main())
