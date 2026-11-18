#!/usr/bin/env python3
"""Interleave frozen baseline/candidate HTTP+Auto captures on the same manifest.

Acquisition-only benchmark: no gateway, regional queue, TiKV or S3 delivery.
One site process at a time, each admitting at most two page jobs at 1 rps/origin.
"""
import argparse
import hashlib
import json
import math
from collections import Counter
from pathlib import Path
import subprocess
from diagnose import diagnose

REPORTER_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def binary_hash(path):
    with path.open("rb") as binary:
        return hashlib.file_digest(binary, "sha256").hexdigest()


def percentile(values, fraction):
    values = sorted(values)
    return values[max(0, math.ceil(len(values) * fraction) - 1)] if values else None


def confirmed_refusal(error):
    # Unknown robots/DNS availability and deadlines are technical failures.
    # Only core-generated positive denial signals may leave that denominator.
    return (error.startswith("fetch: browser upgrade failed after HTTP ")
            and ": access restricted: main browser document denied;" in error) or error.startswith((
        "Access denied by robots.txt", "access restricted:",
        "robots.txt denied ", "robots.txt verification unavailable: robots.txt denied ",
        "host is in a Cloudflare/access-restriction cooldown",
        "policy denied: origin access restriction cooldown",
    ))


def observation(root, page, mode):
    directory = root / page["id"] / mode
    result = directory / "result.json"
    skipped = directory / "skipped.json"
    if not result.exists():
        error = json.loads(skipped.read_text())["reason"] if skipped.exists() else ""
        refused = confirmed_refusal(error)
        if skipped.exists() and mode != "http":
            refused |= observation(root, page, "http")["confirmed_refusal"]
        return {"usable": False, "category": "skipped_policy" if skipped.exists() else "pending",
                "elapsed_ms": None, "error": error,
                "confirmed_refusal": refused}
    result = json.loads(result.read_text())
    markdown = result.get("markdown", {}).get("raw_markdown", "").strip()
    error = result.get("error_message", "")
    usable = bool(result.get("success") and markdown)
    category = "acquired" if usable else "empty_content" if result.get("success") else diagnose(result, directory)["category"]
    execution = result.get("execution") or {}
    start, end = execution.get("started_at_ms"), execution.get("finished_at_ms")
    elapsed = end - start if start and end and end >= start else None
    return {"usable": usable, "category": category, "elapsed_ms": elapsed,
            "error": error, "attempts": len(execution.get("attempts", [])),
            "confirmed_refusal": not usable and confirmed_refusal(error),
            "upgrade_reason": execution.get("upgrade_reason")}


def summarize(manifest, output, labels_to_read=("baseline", "candidate")):
    rows = []
    for page in manifest:
        for mode in ("http", "auto"):
            rows.append({"id": page["id"], "url": page["url"], "mode": mode,
                         "control": page.get("role") == "control",
                         **{label: observation(output / label, page, mode)
                            for label in labels_to_read}})
    groups = {}
    for control in (False, True):
        for mode in ("http", "auto"):
            selected = [r for r in rows if r["control"] == control and r["mode"] == mode]
            labels = {}
            paired = [r for r in selected if all(r[label]["usable"] for label in labels_to_read)]
            for label in labels_to_read:
                successful = [r[label]["elapsed_ms"] for r in selected if r[label]["usable"] and r[label]["elapsed_ms"] is not None]
                elapsed = [r[label]["elapsed_ms"] for r in selected if r[label]["elapsed_ms"] is not None]
                common = [r[label]["elapsed_ms"] for r in paired if r[label]["elapsed_ms"] is not None]
                usable_count = sum(r[label]["usable"] for r in selected)
                refusals = sum(r[label]["confirmed_refusal"] for r in selected)
                pending = sum(r[label]["category"] == "pending" for r in selected)
                denominator = len(selected) - refusals
                technical_failures = denominator - usable_count - pending
                rate = technical_failures / denominator if denominator and not pending else None
                labels[label] = {"planned": len(selected), "usable": usable_count,
                                 "usable_rate": usable_count / len(selected) if selected else None,
                                 "categories": dict(Counter(r[label]["category"] for r in selected)),
                                 "success_p50_ms": percentile(successful, .5), "success_p95_ms": percentile(successful, .95),
                                 "all_p95_ms": percentile(elapsed, .95),
                                 "both_success_count": len(paired) if len(labels_to_read) == 2 else None,
                                 "both_success_p95_ms": percentile(common, .95) if len(labels_to_read) == 2 else None,
                                 "confirmed_refusals": refusals, "technical_denominator": denominator,
                                 "technical_failures": technical_failures, "pending": pending,
                                 "technical_failure_rate": rate,
                                 "technical_target_below_3pct_met": rate < .03 if rate is not None else None}
            groups[("controls" if control else "mainstream") + "/" + mode] = labels
    provenance_path = output / "provenance.json"
    provenance = json.loads(provenance_path.read_text()) if provenance_path.exists() else None
    valid = (provenance["baseline"]["sha256"] != provenance["candidate"]["sha256"]) if provenance else None
    return {"comparison_valid": valid,
            "reporter_sha256": REPORTER_SHA256,
            "scope": "local acquisition only; not durable delivery or fleet capacity",
            "latency": "ExecutionReport end-start milliseconds; nearest-rank percentiles; pending/skipped have no latency",
            "success": "pipeline success and nonempty Markdown; not independent body-quality verification",
            "technical_failure_definition": "All planned pages except positively confirmed robots/access refusals; DNS/robots unavailability, deadlines, HTTP errors and empty content remain failures. Pending results prevent acceptance.",
            "groups": groups, "rows": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--report-only", action="store_true")
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text())
    args.output.mkdir(parents=True, exist_ok=True)
    if not args.report_only:
        provenance = {label: {"binary": str(binary.resolve()), "sha256": binary_hash(binary)}
                      for label, binary in (("baseline", args.baseline), ("candidate", args.candidate))}
        if provenance["baseline"]["sha256"] == provenance["candidate"]["sha256"]:
            raise SystemExit("identical baseline/candidate binaries: rebuild in separate Cargo target directories")
        provenance["manifest_sha256"] = hashlib.sha256(args.manifest.read_bytes()).hexdigest()
        provenance["order"] = "alternate baseline/candidate first by site; sequential site processes"
        path = args.output / "provenance.json"
        if path.exists() and json.loads(path.read_text()) != provenance:
            raise SystemExit("different binaries/manifest: use a new output directory")
        path.write_text(json.dumps(provenance, indent=2))
        sites = list(dict.fromkeys(page["site"] for page in manifest))
        for index, site in enumerate(sites):
            order = ("baseline", "candidate") if index % 2 == 0 else ("candidate", "baseline")
            for label in order:
                print(f"{index + 1}/{len(sites)} {site} {label}", flush=True)
                with (args.output / f"{site}-{label}.log").open("a") as log:
                    subprocess.run([str(getattr(args, label).resolve()), str(args.manifest.resolve()),
                                    str((args.output / label).resolve()), site, "http,auto"],
                                   stdout=log, stderr=log, check=True, timeout=600)
            (args.output / "summary.json").write_text(json.dumps(summarize(manifest, args.output), indent=2))
    (args.output / "summary.json").write_text(json.dumps(summarize(manifest, args.output), indent=2))


if __name__ == "__main__":
    main()
