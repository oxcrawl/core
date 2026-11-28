#!/usr/bin/env python3
"""Interleave frozen baseline/candidate HTTP+Auto captures on the same manifest.

Acquisition-only benchmark: no gateway, regional queue, TiKV or S3 delivery.
One site process at a time, each admitting at most two page jobs at 1 rps/origin.
"""
import argparse
import hashlib
import json
import math
import os
import signal
from collections import Counter
from pathlib import Path
import subprocess
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit
from diagnose import diagnose

REPORTER_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
SITE_TIMEOUT_SECONDS = 600


def write_json(path, value):
    with NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as file:
        temporary = Path(file.name)
        try:
            json.dump(value, file, indent=2)
            file.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def capture_site(command, log):
    try:
        process = subprocess.Popen(command, stdout=log, stderr=log, start_new_session=True)
    except OSError as error:
        return f"could not start capture: {error.strerror}"
    with process:
        try:
            status = process.wait(timeout=SITE_TIMEOUT_SECONDS)
            return f"capture exited with status {status}" if status else None
        except subprocess.TimeoutExpired:
            return f"capture exceeded the {SITE_TIMEOUT_SECONDS:g}-second site deadline"
        finally:
            if process.returncode != 0:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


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


def observation(root, page, mode, capture_failure=None):
    any_markers = page.get("markdown_contains_any", [])
    all_markers = page.get("markdown_contains_all", [])
    expected_path = page.get("expected_final_path")
    has_content_check = bool(any_markers or all_markers or expected_path)
    directory = root / page["id"] / mode
    result = directory / "result.json"
    skipped = directory / "skipped.json"
    captured_site = directory / "site.json"
    if captured_site.exists() and (result.exists() or skipped.exists()):
        captured_url = json.loads(captured_site.read_text())["url"]
        if captured_url != page["url"]:
            raise ValueError(f"{directory}: manifest URL differs from the captured URL")
    if not result.exists():
        if skipped.exists():
            category = "skipped_policy"
            error = json.loads(skipped.read_text())["reason"]
            refused = confirmed_refusal(error)
            if mode != "http":
                refused |= observation(root, page, "http", capture_failure)["confirmed_refusal"]
        else:
            category = "capture_failed" if capture_failure else "pending"
            error = capture_failure or ""
            refused = False
        return {"usable": False, "category": category,
                "elapsed_ms": None, "error": error, "final_url": None,
                "confirmed_refusal": refused, "usable_after_content_checks": False,
                "structured_video_description": False,
                "content_evidence": ("pending" if category == "pending" else "failed") if has_content_check else None}
    result = json.loads(result.read_text())
    markdown = result.get("markdown", {}).get("raw_markdown", "").strip()
    error = result.get("error_message", "")
    usable = bool(result.get("success") and markdown)
    warnings = (result.get("content_quality") or {}).get("warnings", [])
    final_url = result.get("final_url") or ""
    evidence = None
    if has_content_check:
        normalized = " ".join(markdown.casefold().split())
        required = all(" ".join(marker.casefold().split()) in normalized for marker in all_markers)
        alternatives = not any_markers or any(
            " ".join(marker.casefold().split()) in normalized for marker in any_markers
        )
        destination_matches = True
        if expected_path:
            requested, final = urlsplit(page["url"]), urlsplit(final_url)
            destination_matches = (final.scheme, final.netloc, final.path) == (
                requested.scheme, requested.netloc, expected_path,
            )
        evidence = "verified" if usable and required and alternatives and destination_matches else "failed"
    category = "acquired" if usable else "empty_content" if result.get("success") else diagnose(result, directory)["category"]
    execution = result.get("execution") or {}
    start, end = execution.get("started_at_ms"), execution.get("finished_at_ms")
    elapsed = end - start if start and end and end >= start else None
    return {"usable": usable, "usable_after_content_checks": usable and evidence != "failed",
            "category": category, "elapsed_ms": elapsed, "final_url": final_url,
            "error": error, "attempts": len(execution.get("attempts", [])),
            "confirmed_refusal": not usable and confirmed_refusal(error),
            "structured_video_description": usable and "structured_video_description" in warnings,
            "content_evidence": evidence,
            "upgrade_reason": execution.get("upgrade_reason")}


def summarize(manifest, output, labels_to_read=("baseline", "candidate")):
    failures_path = output / "capture-failures.json"
    failures = json.loads(failures_path.read_text()) if failures_path.exists() else {}
    rows = []
    for page in manifest:
        for mode in ("http", "auto"):
            rows.append({"id": page["id"], "url": page["url"], "mode": mode, "site": page.get("site"),
                         "control": page.get("role") == "control",
                         "markdown_contains_any": page.get("markdown_contains_any", []),
                         "markdown_contains_all": page.get("markdown_contains_all", []),
                         "expected_final_path": page.get("expected_final_path"),
                         **{label: observation(output / label, page, mode, failures.get(label, {}).get(page.get("site")))
                            for label in labels_to_read}})
    groups = {}
    for control in (False, True):
        for mode in ("http", "auto"):
            selected = [r for r in rows if r["control"] == control and r["mode"] == mode]
            labels = {}
            paired = [r for r in selected if all(r[label]["usable"] for label in labels_to_read)]
            verified_timed = [
                row for row in selected if len(labels_to_read) == 2 and all(
                    row[label]["content_evidence"] == "verified"
                    and row[label]["elapsed_ms"] is not None for label in labels_to_read
                )
            ]
            for label in labels_to_read:
                successful = [r[label]["elapsed_ms"] for r in selected if r[label]["usable"] and r[label]["elapsed_ms"] is not None]
                elapsed = [r[label]["elapsed_ms"] for r in selected if r[label]["elapsed_ms"] is not None]
                common = [r[label]["elapsed_ms"] for r in paired if r[label]["elapsed_ms"] is not None]
                usable_count = sum(r[label]["usable"] for r in selected)
                checked_count = sum(r[label]["usable_after_content_checks"] for r in selected)
                refusals = sum(r[label]["confirmed_refusal"] for r in selected)
                pending = sum(r[label]["category"] == "pending" for r in selected)
                uncaptured = sum(r[label]["category"] == "capture_failed" for r in selected)
                failed_sites = {r["site"] for r in selected if r["site"] in failures.get(label, {})}
                denominator = len(selected) - refusals
                technical_failures = denominator - usable_count - pending - uncaptured
                rate = technical_failures / denominator if denominator and not (pending or failed_sites) else None
                evidence = Counter(r[label]["content_evidence"] for r in selected if r[label]["content_evidence"] is not None)
                labels[label] = {"planned": len(selected), "usable": usable_count,
                                 "usable_rate": usable_count / len(selected) if selected else None,
                                 "usable_after_content_checks": checked_count,
                                 "usable_rate_after_content_checks": checked_count / len(selected) if selected else None,
                                 "structured_video_descriptions": sum(r[label]["structured_video_description"] for r in selected),
                                 "categories": dict(Counter(r[label]["category"] for r in selected)),
                                 "success_p50_ms": percentile(successful, .5), "success_p95_ms": percentile(successful, .95),
                                 "all_p95_ms": percentile(elapsed, .95),
                                 "both_success_count": len(paired) if len(labels_to_read) == 2 else None,
                                 "both_success_p95_ms": percentile(common, .95) if len(labels_to_read) == 2 else None,
                                 "both_content_verified_timed_count": len(verified_timed),
                                 "both_content_verified_p95_ms": percentile(
                                     [row[label]["elapsed_ms"] for row in verified_timed], .95
                                 ),
                                 "confirmed_refusals": refusals, "technical_denominator": denominator,
                                 "technical_failures": technical_failures, "pending": pending,
                                 "uncaptured": uncaptured, "capture_job_failures": len(failed_sites),
                                 "technical_failure_rate": rate,
                                 "technical_target_below_3pct_met": rate < .03 if rate is not None else None,
                                 "content_evidence": {"planned": sum(evidence.values()),
                                                      **{status: evidence[status] for status in ("verified", "failed", "pending")}}}
            groups[("controls" if control else "mainstream") + "/" + mode] = labels
    provenance_path = output / "provenance.json"
    provenance = json.loads(provenance_path.read_text()) if provenance_path.exists() else None
    valid = (provenance["baseline"]["sha256"] != provenance["candidate"]["sha256"]) if provenance else None
    return {"comparison_valid": valid,
            "capture_complete": not any(failures.values()) and all(
                row[label]["category"] != "pending" for row in rows for label in labels_to_read
            ),
            "capture_failures": failures,
            "reporter_sha256": REPORTER_SHA256,
            "scope": "local acquisition only; not durable delivery or fleet capacity",
            "latency": "ExecutionReport end-start milliseconds; nearest-rank percentiles; pending/skipped have no latency",
            "success": "pipeline success and nonempty Markdown; not independent body-quality verification",
            "success_after_content_checks": "Pipeline success and nonempty Markdown, with all configured content and destination checks passing on annotated pages. Unannotated pages have no independent content check.",
            "content_evidence_definition": "Annotated pages must pass all configured checks. Markdown matching ignores case and normalizes whitespace. Expected final paths require the requested origin and exact path, ignoring query and fragment.",
            "capture_manifest_sha256": provenance.get("manifest_sha256") if provenance else None,
            "technical_failure_definition": "All planned pages except positively confirmed robots/access refusals; DNS/robots unavailability, deadlines, HTTP errors and empty content remain failures. Pending results and capture job failures prevent acceptance.",
            "groups": groups, "rows": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--report-only", action="store_true")
    parser.add_argument("--summary-path", type=Path)
    args = parser.parse_args()
    manifest_bytes = args.manifest.read_bytes()
    manifest = json.loads(manifest_bytes)
    for page in manifest:
        if "expected_final_path" in page:
            path = page["expected_final_path"]
            if not isinstance(path, str) or not path.startswith("/") or path.startswith("//") or any(c in path for c in "?#"):
                parser.error(f"{page['id']}: expected_final_path must be an absolute URL path")
        for field in ("markdown_contains_any", "markdown_contains_all"):
            if field not in page:
                continue
            markers = page[field]
            if not isinstance(markers, list) or not markers or not all(
                isinstance(marker, str) and marker.strip() for marker in markers
            ):
                parser.error(f"{page['id']}: {field} must be a nonempty list of nonblank strings")
    manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
    args.output.mkdir(parents=True, exist_ok=True)
    summary_path = args.summary_path or args.output / "summary.json"

    def write_summary():
        report = summarize(manifest, args.output)
        report["report_manifest_sha256"] = manifest_sha256
        write_json(summary_path, report)

    if not args.report_only:
        provenance = {label: {"binary": str(binary.resolve()), "sha256": binary_hash(binary)}
                      for label, binary in (("baseline", args.baseline), ("candidate", args.candidate))}
        if provenance["baseline"]["sha256"] == provenance["candidate"]["sha256"]:
            raise SystemExit("identical baseline/candidate binaries: rebuild in separate Cargo target directories")
        provenance["manifest_sha256"] = manifest_sha256
        provenance["order"] = "alternate baseline/candidate first by site; sequential site processes"
        path = args.output / "provenance.json"
        if path.exists() and json.loads(path.read_text()) != provenance:
            raise SystemExit("different binaries/manifest: use a new output directory")
        write_json(path, provenance)
        failures_path = args.output / "capture-failures.json"
        failures = json.loads(failures_path.read_text()) if failures_path.exists() else {}
        sites = list(dict.fromkeys(page["site"] for page in manifest))
        for index, site in enumerate(sites):
            order = ("baseline", "candidate") if index % 2 == 0 else ("candidate", "baseline")
            pages = [page for page in manifest if page["site"] == site]
            for label in order:
                print(f"{index + 1}/{len(sites)} {site} {label}", flush=True)
                out = args.output / label
                with (args.output / f"{site}-{label}.log").open("a") as log:
                    error = capture_site([str(getattr(args, label).resolve()), str(args.manifest.resolve()),
                                          str(out.resolve()), site, "http,auto"], log)
                if error is None and any(
                    not any((out / page["id"] / mode / name).is_file()
                            for name in ("result.json", "skipped.json"))
                    for page in pages for mode in ("http", "auto")
                ):
                    error = "capture exited without writing all planned results"
                if error:
                    failures.setdefault(label, {})[site] = error
                else:
                    failures.get(label, {}).pop(site, None)
                write_json(failures_path, failures)
            write_summary()
        if any(failures.values()):
            raise SystemExit(f"capture failed for {sum(map(len, failures.values()))} site/version invocation(s); see {summary_path}")
    write_summary()


if __name__ == "__main__":
    main()
