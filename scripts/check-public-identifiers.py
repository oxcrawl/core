#!/usr/bin/env python3
"""Reject live AWS account and resource ids in files that can be published."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

FIXTURE_ACCOUNTS = {"123456789012", "012345678901", "999999999999", "000000000000"}
FIXTURE_RESOURCES = {
    "i-0123456789abcdef0",
    "i-0fedcba9876543210",
    "vpc-0123456789abcdef0",
    "vpc-0123456789abcdef1",
    "sg-0123456789abcdef0",
    "vol-0123456789abcdef0",
    "vol-0123456789abcdef1",
    "vol-0123456789abcdef2",
    "vol-0123456789abcdef3",
}

ACCOUNT_LINE = re.compile(
    r"arn:aws|dkr\.ecr|amazonaws\.com|SourceAccount|AWS_ACCOUNT|aws_account|"
    r"\baccount\b|native-release-|request-audit-|security-audit-",
    re.IGNORECASE,
)
ACCOUNT = re.compile(r"(?<![0-9])(\d{12})(?![0-9])")
RESOURCE = re.compile(r"\b((?:i|vpc|sg|vol|ami)-[0-9a-f]{8,17})\b")


def _fixture_resource(resource: str) -> bool:
    if resource in FIXTURE_RESOURCES:
        return True
    body = resource.split("-", 1)[1]
    return len(body) >= 8 and len(set(body)) == 1


def violations(text: str) -> list[str]:
    found: list[str] = []
    for number, line in enumerate(text.splitlines(), 1):
        if ACCOUNT_LINE.search(line):
            for account in ACCOUNT.findall(line):
                if account not in FIXTURE_ACCOUNTS:
                    found.append(f"{number}: AWS account {account}")
        for resource in RESOURCE.findall(line):
            if not _fixture_resource(resource):
                found.append(f"{number}: resource id {resource}")
    return found


def published_files(root: Path) -> list[Path]:
    if (root / ".git").exists() or (root / ".git").is_symlink():
        listed = subprocess.check_output(
            ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
            cwd=root,
        )
        return [root / Path(name) for name in listed.decode().split("\0") if name]
    files: list[Path] = []
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        relative = path.relative_to(root)
        if relative.name == "production.local.env" or relative.parts[:3] == ("deploy", "aws", "local"):
            continue
        if any(part.startswith(".") or part in {"target", "dist"} for part in relative.parts):
            continue
        files.append(path)
    return files


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    failed = False
    for path in published_files(root):
        if path.suffix.lower() in {".png", ".jpg", ".jpeg", ".gif", ".webp", ".pdf", ".gz", ".zip", ".woff", ".woff2"}:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        items = violations(text)
        if not items:
            continue
        failed = True
        relative = path.relative_to(root)
        for item in items:
            print(f"{relative}:{item}", file=sys.stderr)
    if failed:
        print("Published files must use the example account and resource ids.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
