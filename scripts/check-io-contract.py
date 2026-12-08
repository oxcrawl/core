#!/usr/bin/env python3
"""Direct-I/O regression guard. --strict denies outstanding core-owned findings.

This is a conservative lexical tripwire, not proof of syscall compliance.
Approved library-managed transports are recorded explicitly, never audited as
io_uring. scripts/trace-fetch-io.sh provides separate syscall evidence.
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
    "raw-file-payload": r"\blibc\s*::\s*(?:pread(?:64|v2?)?|pwrite(?:64|v2?)?|splice|vmsplice|ftruncate(?:64)?|f(?:data)?sync)\s*\(",
    "tokio-net": r"\btokio\s*::\s*net\b|\bconnect_async\s*\(",
    "blocking-io-adapter": r"\bspawn_blocking\s*\(",
    "unbounded": r"\bunbounded(?:_channel)?\s*\(",
    "system-dns": r"\bto_socket_addrs\s*\(",
    "default-http": r"\bHttpsConnectorBuilder\b|\bhyper_rustls\s*::\s*HttpsConnectorBuilder\b|\bAmazonS3Builder\b|\bTransactionClient\s*::\s*new\b",
    "sqlite": r"\brusqlite\b",
}


# Former ring start/join spawn_blocking call sites were removed; startup and
# teardown now join ring threads synchronously on the orchestrator.
RING_LIFECYCLE = {}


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


def validate_contract(contract):
    required = {"schema", "required_backend", "scope", "external_services",
                "unmigrated_transports", "external_dependencies"}
    if not isinstance(contract, dict) or set(contract) != required:
        raise ValueError("invalid I/O contract fields")
    if type(contract["schema"]) is not int or contract["schema"] != 2:
        raise ValueError("unsupported I/O contract schema")
    if contract["scope"] != "core_owned_io" or contract["required_backend"] != "io_uring":
        raise ValueError("unsupported I/O scope or backend")
    for name in ("external_services", "unmigrated_transports"):
        values = contract[name]
        if not isinstance(values, list) or any(not isinstance(v, str) or not v.strip() for v in values):
            raise ValueError(f"{name} must contain nonempty strings")
        if len(values) != len(set(values)):
            raise ValueError(f"duplicate {name}")
    dependencies = contract["external_dependencies"]
    if not isinstance(dependencies, list):
        raise ValueError("external_dependencies must be an array")
    ids, exclusions = set(), {}
    for dependency in dependencies:
        if not isinstance(dependency, dict) or set(dependency) != {"id", "library", "reason", "source_findings"}:
            raise ValueError("invalid external dependency fields")
        for name in ("id", "library", "reason"):
            if not isinstance(dependency[name], str) or not dependency[name].strip():
                raise ValueError(f"external dependency requires {name}")
        if dependency["id"] in ids:
            raise ValueError("duplicate external dependency id")
        ids.add(dependency["id"])
        if not isinstance(dependency["source_findings"], dict):
            raise ValueError("source_findings must be an object")
        for key, count in dependency["source_findings"].items():
            parts = key.split("|", 2)
            if len(parts) != 3 or not parts[0].startswith("crates/") or "*" in parts[0] or ".." in parts[0] or not parts[0].endswith(".rs"):
                raise ValueError("external exclusions must name an exact Rust source finding")
            _, rule, line = parts
            if rule != "default-http" and not (rule == "tokio-net" and "connect_async" in line and "tokio::" not in line):
                raise ValueError("direct sockets, DNS, files, CPU adapters and queues cannot be excluded as library internals")
            if not line.strip() or "\n" in line or "\r" in line or type(count) is not int or not 0 < count <= 2**64 - 1:
                raise ValueError("invalid external source finding or count")
            if key in exclusions:
                raise ValueError("duplicate external source finding")
            exclusions[key] = count
    return exclusions


def classify_findings(findings, exclusions):
    owned, external = {}, {}
    for key, count in findings.items():
        excluded = min(count, exclusions.get(key, 0))
        if excluded:
            external[key] = excluded
        if count > excluded:
            owned[key] = count - excluded
    return owned, external


def strict_blocked(owned, contract):
    return bool(owned or contract["unmigrated_transports"])


def allowance_increases(current, previous):
    """Keys that grew, but only when the recorded total grew too.

    A file move rewrites the path in the key and drops the old one. That is
    not a larger allowance. A net-new call site raises the total and is refused.
    """
    increases = {key: count for key, count in current.items() if count > previous.get(key, 0)}
    if increases and sum(current.values()) > sum(previous.values()):
        return increases
    return {}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--report", action="store_true", help="raw findings, including dependency call sites")
    parser.add_argument("--classified-report", action="store_true", help="separate owned findings and excluded dependency call sites")
    parser.add_argument("--baseline-ref")
    args = parser.parse_args()
    try:
        contract = json.loads((ROOT / "scripts/io-contract.json").read_text())
        exclusions = validate_contract(contract)
        baseline = json.loads((ROOT / "scripts/io-debt.json").read_text())
        if any(count > baseline.get(key, 0) for key, count in exclusions.items()):
            raise ValueError("external exclusions must reference existing recorded call sites without increasing counts")
    except (OSError, ValueError, TypeError) as error:
        print(f"Invalid I/O contract: {error}", file=sys.stderr)
        return 1
    findings = scan()
    owned, external = classify_findings(findings, exclusions)
    owned, lifecycle = classify_findings(owned, RING_LIFECYCLE)
    if args.report:
        print(json.dumps(findings, indent=2))
        return 0
    if args.classified_report:
        print(json.dumps({"scope": contract["scope"], "owned_findings": owned,
                          "excluded_dependency_findings": external,
                          "permitted_ring_lifecycle": lifecycle,
                          "owned_transport_gaps": contract["unmigrated_transports"],
                          "external_dependencies": contract["external_dependencies"]}, indent=2))
        return 0
    if args.baseline_ref:
        if not re.fullmatch(r"[0-9a-f]{40}", args.baseline_ref):
            parser.error("baseline ref must be a full commit SHA")
        previous = subprocess.run(["git", "show", f"{args.baseline_ref}:scripts/io-debt.json"], cwd=ROOT, text=True, capture_output=True)
        if previous.returncode == 0:
            old = json.loads(previous.stdout)
            increases = allowance_increases(baseline, old)
            if increases:
                print("Refusing to increase the migration allowance:", json.dumps(increases, indent=2), file=sys.stderr)
                return 1
        elif subprocess.run(["git", "cat-file", "-e", args.baseline_ref], cwd=ROOT, capture_output=True).returncode:
            parser.error("baseline commit is not available locally")
        else:
            print("Initial migration baseline: requires review as a new repository contract.")
        previous_contract = subprocess.run(["git", "show", f"{args.baseline_ref}:scripts/io-contract.json"], cwd=ROOT, text=True, capture_output=True)
        if previous_contract.returncode == 0:
            old_contract = json.loads(previous_contract.stdout)
            if old_contract.get("schema") == 2:
                try:
                    old_exclusions = validate_contract(old_contract)
                except (ValueError, TypeError) as error:
                    print(f"Invalid baseline I/O contract: {error}", file=sys.stderr)
                    return 1
                increases = allowance_increases(exclusions, old_exclusions)
                if increases:
                    print("Refusing to expand external dependency exclusions:", json.dumps(increases, indent=2), file=sys.stderr)
                    return 1
            elif old_contract.get("schema") == 1:
                print("Introducing explicit external dependency scope; review the recorded integration call sites.")
            else:
                print("Unsupported baseline I/O contract schema", file=sys.stderr)
                return 1
    # Regression admission still checks ALL source findings: declaring an
    # external dependency cannot authorize a new direct-I/O call site.
    introduced = {key: count for key, count in findings.items() if count > baseline.get(key, 0)}
    if introduced:
        print("New or changed production I/O debt (migration baseline is not approval):", file=sys.stderr)
        print(json.dumps(introduced, indent=2), file=sys.stderr)
        return 1
    gaps = contract["unmigrated_transports"]
    if args.strict and strict_blocked(owned, contract):
        print(f"STRICT RELEASE BLOCKED: {sum(owned.values())} core-owned source findings; {len(gaps)} owned transport gaps; {sum(external.values())} dependency call-site findings excluded", file=sys.stderr)
        for gap in gaps:
            print(f"  {gap}", file=sys.stderr)
        return 1
    label = "Strict core-owned I/O source gate passed" if args.strict else "I/O regression gate passed (scope: core_owned_io)"
    print(f"{label}; {sum(owned.values())} owned source findings remain; {sum(external.values())} dependency call-site findings excluded; {sum(lifecycle.values())} ring lifecycle call sites. Third-party I/O is outside the audit scope.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
