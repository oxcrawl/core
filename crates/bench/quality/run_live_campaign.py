"""Run the 1k pilot and the complete frozen campaign, recycling workers by wave."""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

from live_report import analyze, markdown


def publish(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2))
    tmp.replace(path)
    if isinstance(data, dict) and "modes" in data:
        tmp.write_text(markdown(data))
        tmp.replace(path.with_suffix(".md"))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("manifest", type=Path)
    p.add_argument("folder", type=Path)
    p.add_argument("baseline", type=Path)
    p.add_argument("candidate", type=Path)
    p.add_argument(
        "--runner", type=Path, default=Path(__file__).with_name("live_paired.py")
    )
    p.add_argument(
        "--pilot-optimized",
        type=Path,
        help="validate a third binary between the pilot and full run",
    )
    p.add_argument("--policy-folder", type=Path)
    p.add_argument("--jobs", type=int, choices=range(1,17), default=16)
    args = p.parse_args()
    runner_options = ["--jobs", str(args.jobs)]
    if args.policy_folder:
        runner_options.extend(["--policy-folder", str(args.policy_folder)])
    args.folder.mkdir(parents=True, exist_ok=True)
    for stop in range(1000, 100001, 1000):
        # Recreate both workers together; policy journal and completed cells persist.
        for attempt in range(3):
            child = subprocess.run(
                [
                    sys.executable,
                    str(args.runner),
                    "run",
                    str(args.manifest),
                    str(args.folder),
                    str(args.baseline),
                    str(args.candidate),
                    "--limit",
                    str(stop),
                    *runner_options,
                ],
                check=False,
            )
            if child.returncode == 0:
                break
            if attempt == 2:
                raise SystemExit(f"wave {stop} stopped after three runner failures")
            time.sleep(5)
        if stop == 1000:
            pilot = analyze(args.manifest, args.folder, pilot=True)
            if not pilot["complete"]:
                raise RuntimeError("incomplete pilot")
            metrics = [
                json.loads(line)
                for line in (args.folder / "resources.jsonl").read_text().splitlines()
            ]
            start = metrics[0]
            elapsed = time.time() - start["at"]
            pilot["resources"] = {
                "elapsed_seconds": elapsed,
                "projected_full_hours": elapsed * 100 / 3600,
                "sampled_host_network_bytes": sum(
                    metrics[-1][k] - start[k]
                    for k in ("host_rx_bytes", "host_tx_bytes")
                ),
                "peak_sampled_host_chrome_rss_sum_kib": max(
                    m["host_chrome_rss_sum_kib"] for m in metrics
                ),
            }
            publish(args.folder / "pilot.json", pilot)
            if args.pilot_optimized:
                subprocess.run(
                    [
                        sys.executable,
                        str(Path(__file__).with_name("verify_live_fix.py")),
                        str(args.manifest),
                        str(args.folder),
                        str(args.folder / "pilot-fix"),
                        str(args.candidate),
                        str(args.pilot_optimized),
                        str(args.runner),
                        "--pilot-only",
                    ],
                    check=True,
                )
        if stop % 10000 == 0 and stop < 100000:
            publish(args.folder / "interim.json", analyze(args.manifest, args.folder))
        publish(
            args.folder / "progress.json",
            {"completed_sites": stop, "planned_sites": 100000, "updated": time.time()},
        )
    publish(args.folder / "report.json", analyze(args.manifest, args.folder))


if __name__ == "__main__":
    main()
