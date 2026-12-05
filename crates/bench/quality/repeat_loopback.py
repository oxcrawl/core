#!/usr/bin/env python3
"""Run independent repetitions of the Core loopback HTTP benchmark."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import tempfile

METRICS = {
    "verified_pages_per_second": ("verified_pages_per_second",),
    "fetch_p99_ms": ("verified_fetch_ms", "p99"),
    "processing_p99_ms": ("verified_process_ms", "p99"),
}


def trial_metrics(report, pages):
    if report["requested"] != pages or report["verified"] != pages:
        raise ValueError("the report did not verify the requested page count")
    for field in ("failed", "invalid_content", "missing", "duplicate_or_unexpected"):
        if report[field] != 0:
            raise ValueError(f"the report contains nonzero {field}")

    values = {}
    for name, path in METRICS.items():
        value = report
        for key in path:
            value = value[key]
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise ValueError(f"invalid {name} reading")
        values[name] = value
    return values


def run_trial(binary, pages, timeout):
    try:
        process = subprocess.run(
            [binary, "measure", str(pages)],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            env={"OXCRAWL_ROBOTS_REDIS_URL": ""},
            check=False,
        )
    except subprocess.TimeoutExpired:
        return {"error": f"benchmark exceeded {timeout} seconds"}, None

    trial = {"exit_code": process.returncode}
    if process.stderr:
        trial["stderr_tail"] = process.stderr[-1024:]
    try:
        report = json.loads(process.stdout)
    except ValueError:
        trial["error"] = "benchmark did not return a JSON report"
        return trial, None

    trial["report"] = report
    if process.returncode != 0:
        trial["error"] = "benchmark exited unsuccessfully"
        return trial, None
    try:
        return trial, trial_metrics(report, pages)
    except (KeyError, TypeError, ValueError) as error:
        trial["error"] = f"incomplete benchmark report: {error}"
        return trial, None


def summarize(samples):
    if any(sample is None for sample in samples):
        return None
    summary = {}
    for name in METRICS:
        values = [sample[name] for sample in samples]
        summary[name] = {
            "min": min(values),
            "median": statistics.median(values),
            "max": max(values),
        }
    return summary


def linux_cpu_model():
    with Path("/proc/cpuinfo").open(encoding="utf-8", errors="replace") as stream:
        for line in stream:
            key, _, value = line.partition(":")
            if key.strip() == "model name":
                return value.strip()
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="path to the compiled crawl4rs-biglocal executable")
    parser.add_argument("--pages", type=int, default=2000)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--timeout", type=int, default=600, help="seconds allowed per benchmark process")
    args = parser.parse_args()
    if not 1 <= args.pages <= 2000 or not 1 <= args.runs <= 20 or not 1 <= args.timeout <= 3600:
        parser.error("expected 1–2000 pages, 1–20 runs, and a 1–3600 second timeout")
    if platform.system() != "Linux":
        parser.error("the loopback benchmark requires Linux")
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        parser.error("binary must be an executable file")

    report = {
        "schema_version": 1,
        "workload": "core-loopback-http",
        "pages": args.pages,
        "environment": {
            "system": platform.system(),
            "kernel_release": platform.release(),
            "architecture": platform.machine(),
            "cpu_model": linux_cpu_model(),
            "available_logical_cpus": len(os.sched_getaffinity(0)),
        },
        "trials": [],
    }
    samples = []
    # Keep every trial on the same binary even if another build replaces the original.
    with tempfile.TemporaryDirectory(prefix="core-loopback-") as directory:
        binary = Path(directory) / "crawl4rs-biglocal"
        shutil.copy2(args.binary, binary)
        with binary.open("rb") as stream:
            report["binary_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
        for _ in range(args.runs):
            result, sample = run_trial(binary, args.pages, args.timeout)
            report["trials"].append(result)
            samples.append(sample)

    report["summary"] = summarize(samples)
    print(json.dumps(report, indent=2, allow_nan=False))
    return 0 if report["summary"] is not None else 1


if __name__ == "__main__":
    raise SystemExit(main())
