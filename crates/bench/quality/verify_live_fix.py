"""Compare the frozen candidate and DNS change after the first complete campaign."""

import argparse
import csv
import json
import random
import sqlite3
import subprocess
import sys
from pathlib import Path

from live_paired import database
from live_report import analyze, classify_detail
from run_live_campaign import publish


def seed_policy(source, destination):
    destination.mkdir(parents=True, exist_ok=True)
    db = database(destination)
    # Sequential campaigns preserve earlier refusals and unexpired cooldowns.
    db.execute("attach database ? as previous", (str(source / "measurements.sqlite"),))
    with db:
        db.execute("insert or ignore into blocked select url from previous.blocked")
        db.execute("""insert into origins select origin,last,until from previous.origins where true
                    on conflict(origin) do update set last=max(last,excluded.last),until=max(until,excluded.until)""")
    db.close()


def choose(manifest, first, subset, pilot=False):
    with manifest.open() as stream:
        domains = {int(rank): domain for rank, domain in csv.reader(stream)}
    if pilot:
        domains = dict(list(domains.items())[:1000])
    per_group = 32 if pilot else 256
    db = sqlite3.connect(
        (first / "measurements.sqlite").resolve().as_uri() + "?mode=ro", uri=True
    )
    cases = []
    controls = []
    for rank, raw in db.execute(
        "select rank,row from runs where version='candidate' and mode='auto' order by rank"
    ):
        if rank not in domains:
            continue
        row = json.loads(raw)
        cause = classify_detail(row)
        if cause in ("dns_missing_ipv4_reply", "dns_missing_ipv6_reply"):
            cases.append(rank)
        elif row["category"] == "success":
            controls.append(rank)
    db.close()
    if not cases or not controls:
        raise ValueError("no observed missing-family failures or success controls")
    rng = random.Random(20261121)
    selected = {
        "dns_failures": rng.sample(cases, min(per_group, len(cases))),
        "successful_controls": rng.sample(controls, min(per_group, len(controls))),
    }
    order = [rank for group in selected.values() for rank in group]
    rng.shuffle(order)
    content = "".join(f"{rank},{domains[rank]}\n" for rank in order)
    if subset.exists() and subset.read_text() != content:
        raise ValueError("validation cohort changed")
    subset.write_text(content)
    publish(subset.with_suffix(".groups.json"), selected)
    return selected


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("manifest", "first", "output", "candidate", "optimized", "runner"):
        p.add_argument(name, type=Path)
    p.add_argument("--pilot-only", action="store_true")
    args = p.parse_args()
    first = analyze(args.manifest, args.first, pilot=args.pilot_only)
    if not first["complete"]:
        raise SystemExit("first campaign is incomplete")
    args.output.mkdir(parents=True, exist_ok=True)
    sub = args.output / "validation.csv"
    groups = choose(args.manifest, args.first, sub, pilot=args.pilot_only)
    validation = args.output / "validation"
    seed_policy(args.first, validation)
    subprocess.run(
        [
            sys.executable,
            str(args.runner),
            "run",
            str(sub),
            str(validation),
            str(args.candidate),
            str(args.optimized),
        ],
        check=True,
    )
    report = analyze(sub, validation)
    if not report["complete"]:
        raise SystemExit("incomplete validation")
    db = sqlite3.connect(validation / "measurements.sqlite")
    for label, ranks in groups.items():
        counts = {}
        for rank in ranks:
            for version, raw in db.execute(
                "select version,row from runs where rank=? and mode='auto'", (rank,)
            ):
                outcome = json.loads(raw)["category"]
                counts.setdefault(version, {}).setdefault(outcome, 0)
                counts[version][outcome] += 1
        report[label] = counts
    db.close()
    publish(validation / "report.json", report)
    if args.pilot_only:
        seed_policy(validation, args.first)
        return
    second = args.output / "full"
    seed_policy(validation, second)
    subprocess.run(
        [
            sys.executable,
            str(Path(__file__).with_name("run_live_campaign.py")),
            str(args.manifest),
            str(second),
            str(args.candidate),
            str(args.optimized),
            "--runner",
            str(args.runner),
        ],
        check=True,
    )


if __name__ == "__main__":
    main()
