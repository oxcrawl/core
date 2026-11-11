#!/usr/bin/env python3
"""Migration regression guard. --strict additionally denies every recorded debt.

This is a conservative lexical tripwire, not proof of syscall compliance.
Dependency transport audit and scripts/trace-fetch-io.sh are separate checks.
"""
import argparse
import collections
import json
import pathlib
import re
import sys
import subprocess

ROOT = pathlib.Path(__file__).resolve().parents[1]
RULES = {
    "sync-fs": r"\bstd\s*::\s*fs\b|\buse\s+std\s*::\s*io\s*::[^;]*(?:BufReader|Write|Read|Seek)",
    "tokio-net": r"\btokio\s*::\s*net\b|\bconnect_async\s*\(",
    "blocking-io-adapter": r"\bspawn_blocking\s*\(",
    "unbounded": r"\bunbounded(?:_channel)?\s*\(",
    "system-dns": r"\bto_socket_addrs\s*\(",
    "default-http": r"\bHttpsConnectorBuilder\b|\bhyper_rustls\s*::\s*HttpsConnectorBuilder\b|\bAmazonS3Builder\b|\bTransactionClient\s*::\s*new\b",
    "sqlite": r"\brusqlite\b",
}


def production_source(source):
    # Existing tests are terminal cfg(test) modules. Do not skip unrelated
    # source after a test module; brace balance handles nested test blocks.
    # Strings/comments are retained, making this gate conservative.
    pattern = re.compile(r"#\[cfg\(test\)\]\s*mod\s+\w+\s*\{")
    while match := pattern.search(source):
        depth, end = 1, match.end()
        while depth and end < len(source):
            depth += (source[end] == "{") - (source[end] == "}")
            end += 1
        source = source[:match.start()] + "\n" * source[match.start():end].count("\n") + source[end:]
    return source


def scan():
    findings = collections.Counter()
    for path in sorted((ROOT / "crates").glob("*/src/**/*.rs")):
        if path.parts[-3] == "bench" or "bench" in path.relative_to(ROOT).parts:
            continue
        source = production_source(path.read_text())
        for rule, pattern in RULES.items():
            for match in re.finditer(pattern, source):
                line = source[source.rfind("\n", 0, match.start()) + 1:source.find("\n", match.start())].strip()
                key = f"{path.relative_to(ROOT)}|{rule}|{line}"
                findings[key] += 1
    return dict(sorted(findings.items()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--report", action="store_true")
    parser.add_argument("--baseline-ref")
    args = parser.parse_args()
    findings = scan()
    if args.report:
        print(json.dumps(findings, indent=2))
        return 0
    baseline = json.loads((ROOT / "scripts/io-debt.json").read_text())
    if args.baseline_ref:
        if not re.fullmatch(r"[0-9a-f]{40}", args.baseline_ref):
            parser.error("baseline ref must be a full commit SHA")
        previous = subprocess.run(["git", "show", f"{args.baseline_ref}:scripts/io-debt.json"], cwd=ROOT, text=True, capture_output=True)
        if previous.returncode == 0:
            old = json.loads(previous.stdout)
            increases = {key: count for key, count in baseline.items() if count > old.get(key, 0)}
            if increases:
                print("Refusing to increase the migration allowance:", json.dumps(increases, indent=2), file=sys.stderr)
                return 1
        elif subprocess.run(["git", "cat-file", "-e", args.baseline_ref], cwd=ROOT, capture_output=True).returncode:
            parser.error("baseline commit is not available locally")
        else:
            print("Initial migration baseline: requires review as a new repository contract.")
    introduced = {key: count for key, count in findings.items() if count > baseline.get(key, 0)}
    gaps = json.loads((ROOT / "scripts/io-contract.json").read_text())["unmigrated_transports"]
    if introduced:
        print("New or changed production I/O debt (migration baseline is not approval):", file=sys.stderr)
        print(json.dumps(introduced, indent=2), file=sys.stderr)
        return 1
    if args.strict and (findings or gaps):
        print(f"STRICT RELEASE BLOCKED: {sum(findings.values())} source findings; {len(gaps)} transport gaps", file=sys.stderr)
        for gap in gaps:
            print(f"  {gap}", file=sys.stderr)
        return 1
    print(f"I/O regression gate passed; {sum(findings.values())} existing findings remain. Full compliance NOT established.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
