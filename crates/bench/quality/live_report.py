"""Read a frozen manifest and acquisition journal without changing either."""

import argparse
import collections
import csv
import hashlib
import json
import math
import re
import sqlite3
from statistics import median
from pathlib import Path


def classify_detail(row):
    error = re.sub(r"https?://[^\s]+", "", row["error"].lower())
    if "certificate not valid for name" in error:
        return "tls_certificate_name_mismatch"
    if "received fatal alert:" in error:
        return "tls_fatal_alert"
    if "cloudflare challenge response" in error:
        return "access_challenge"
    if "net::err_blocked_by_client" in error:
        return "browser_blocked_by_client"
    if row["category"] == "browser":
        if re.search(r" browser policy command rejected(?: \([a-z]+\.[a-z]+\))?$", error):
            return "browser_policy_command_rejected"
        if "browser upgrade returned unusable content" in error and "reason=near-empty content)" in error:
            return "near_empty_after_browser_upgrade"
    if row["category"] == "acquisition" and error.startswith("response content rejected: near-empty content;"):
        return "near_empty_response"
    if error.startswith("access restricted: http access denied; http 403;"):
        return "page_http_403"
    if row["category"] == "robots_unavailable":
        if " fetch: http2 stream reset (attempts=" in error:
            return "http2_stream_reset"
        if " io: eof (attempts=" in error:
            return "unexpected_eof"
    if error == "fetch: http2 goaway before the response finished":
        return "http2_goaway_incomplete"
    if row["category"] == "robots_denied":
        attempts = (row.get("execution") or {}).get("attempts")
        if attempts == [] and error == "access denied by robots.txt":
            return "robots_denied_at_entry"
        if attempts and len(attempts) >= 2:
            previous, denied = attempts[-2:]
            if (
                previous.get("status") in (301, 302, 303, 307, 308)
                and denied.get("status") is None
                and denied.get("url")
                and denied.get("error") == "robots.txt denied " + denied["url"]
            ):
                return "robots_denied_after_redirect"
        return "robots_denied"
    if row["category"] == "empty_markdown":
        execution = row.get("execution") or {}
        mode = execution.get("actual_mode")
        if execution.get("extraction") == "succeeded" and mode in ("browser", "http"):
            return "empty_after_" + mode + "_extraction"
    deadline = re.match(
        r"^(?:policy denied: )?page deadline expired \(budget=\d+ms, "
        r"stage=(acquisition|parsing|extraction|validation_or_policy),",
        error,
    )
    if deadline:
        return "timeout_" + deadline[1]
    if row["category"] == "robots_unavailable":
        deadline = re.search(
            r"\brobots acquisition deadline exceeded \(\d+s total budget, "
            r"stage=(publisher_admission|fetch|regional_policy_update)\)",
            error,
        )
        if deadline:
            return "robots_timeout_" + deadline[1]
    if error == "fetch: http2 stream reset":
        return "http2_stream_reset"
    reset = re.fullmatch(r"fetch: http2 stream reset \(code=(\d{1,10})\)", error)
    if reset:
        return "http2_stream_reset_code_" + reset[1]
    if error == "io: no buffer space available (os error 105)":
        return "network_buffer_exhausted"
    if error == "fetch: uring admission timed out":
        return "crawler_admission_timeout"
    if "os error 99" in error:
        return "local_address_unavailable"
    response_code = re.search(r"\bdns resolver returned rcode=(\d+)\b", error)
    if response_code:
        code = response_code[1]
        return {"2": "dns_servfail", "3": "dns_nxdomain", "5": "dns_refused"}.get(
            code, "dns_rcode_" + code
        )
    if "dns address bound exceeded" in error:
        return "dns_address_limit"
    if "a_received=false, aaaa_received=false" in error:
        return "dns_neither_reply"
    if "dns returned no addresses" in error:
        return "dns_no_addresses"
    if "a_received=false, aaaa_received=true" in error:
        return "dns_missing_ipv4_reply"
    if "a_received=true, aaaa_received=false" in error:
        return "dns_missing_ipv6_reply"
    if re.search(r"\bdns\b", error):
        return "dns_other"
    if "regional origin budget deadline" in error or "policy wait exceeds" in error:
        return "publisher_wait_exceeds_budget"
    if "access restriction cooldown" in error or "access-restriction cooldown" in error:
        return "access_cooldown"
    if "redirect limit" in error or "too many redirects" in error:
        return "redirect_limit"
    if "incomplete policy response" in error or "exceeds parsing limit" in error:
        return "incomplete_policy"
    if row["category"] == "robots_unavailable" or error.startswith(
        ("robots.txt verification unavailable:", "robots.txt unavailable ")
    ):
        status = re.search(r"\bhttp (\d{3})\b", error)
        if status:
            return "robots_http_" + status[1]
    if "challenge" in error or "captcha" in error:
        return "access_challenge"
    if "connection refused" in error:
        return "connection_refused"
    if "deadline" in error or "timed out" in error:
        return "timeout"
    if "tls" in error or "certificate" in error:
        return "tls"
    if row["category"] == "http_error":
        return "http_" + str(row["status"])
    return row["category"]


def pct(num, denom):
    return 100 * num / denom if denom else None


def paired_interval(gains, losses, sites):
    """Conservative approximate interval for P(gain) - P(loss).

    The discordance rate times (2 * conditional gain rate - 1) is the
    paired risk difference. Use simultaneous Wilson intervals with a
    Bonferroni correction; zero discordances still gives a finite interval.
    """
    if not sites:
        return None

    def wilson(k, n):
        if not n:
            return (0.0, 1.0)
        z = 2.2414027276  # two-sided 97.5 percent
        f = k / n
        scale = 1 + z * z / n
        center = (f + z * z / (2 * n)) / scale
        radius = z * math.sqrt(f * (1 - f) / n + z * z / (4 * n * n)) / scale
        return max(0.0, center - radius), min(1.0, center + radius)

    discordant = gains + losses
    endpoints = [
        100 * prob * (2 * win - 1)
        for prob in wilson(discordant, sites)
        for win in wilson(gains, discordant)
    ]
    return [min(endpoints), max(endpoints)]


def analyze(manifest, folder, pilot=False):
    with manifest.open() as file:
        sites = [(int(rank), domain) for rank, domain in csv.reader(file)]
    stamp = json.loads((folder / "provenance.json").read_text())
    if hashlib.sha256(manifest.read_bytes()).hexdigest() != stamp["manifest"]:
        raise ValueError("manifest provenance mismatch")
    if pilot:
        sites = sites[:1000]
    domains = dict(sites)
    db = sqlite3.connect(
        (folder / "measurements.sqlite").resolve().as_uri() + "?mode=ro", uri=True
    )
    # One snapshot for every denominator even while the benchmark is running.
    db.execute("begin")
    results = collections.defaultdict(dict)
    totals = collections.Counter()
    strata = collections.Counter()
    detail = collections.Counter()
    examples = {}
    limited_delivery = collections.Counter()
    regressions = collections.Counter()
    gains = collections.Counter()
    for rank, version, mode, raw in db.execute(
        "select rank,version,mode,row from runs order by rank"
    ):
        if rank not in domains:
            continue
        row = json.loads(raw)
        outcome = row["category"]
        reason = classify_detail(row)
        if outcome == "http_error" and reason == "access_cooldown":
            outcome = "access_restriction"
            row["category"] = outcome
        full_body = outcome == "success" and row.get("saving") == "full" and (row.get("delivered_bytes") or 0) > 0
        results[rank][version, mode] = (outcome, row["elapsed_ms"], reason, full_body)
        totals[version, mode, outcome] += 1
        strata[(rank - 1) // 100000, version, mode, outcome] += 1
        if row.get("saving") in ("reference", "immediate"):
            limited_delivery[version, mode] += 1
        if outcome != "success":
            key = (version, mode, outcome, reason)
            detail[key] += 1
            sample = examples.setdefault(key, [])
            if len(sample) < 5:
                sample.append(dict(site=domains[rank], rank=rank, **row))
    interruptions = db.execute(
        "select coalesce(sum(count),0) from interruptions"
    ).fetchone()[0]
    db.close()
    n = len(sites)
    complete = sum(totals.values()) == 4 * n
    report = {
        "sites": n,
        "completed_cells": sum(totals.values()),
        "planned_cells": 4 * n,
        "pending_cells": 4 * n - sum(totals.values()),
        "complete": complete,
        "interrupted_attempts": interruptions,
        "provenance": stamp,
        "modes": {},
    }
    explicit = {
        v: {
            rank
            for rank, lanes in results.items()
            if any(
                lanes.get((v, m), (None,))[0] == "robots_denied"
                for m in ("http", "auto")
            )
        }
        for v in ("baseline", "candidate")
    }
    protected = {
        rank
        for rank, lanes in results.items()
        if any(result[0] == "paired_protection" for result in lanes.values())
    }
    report["robots_sites"] = {
        "baseline_confirmed": len(explicit["baseline"]),
        "candidate_confirmed": len(explicit["candidate"]),
        "both_confirmed": len(explicit["baseline"] & explicit["candidate"]),
        "baseline_only": len(explicit["baseline"] - explicit["candidate"]),
        "candidate_only": len(explicit["candidate"] - explicit["baseline"]),
        "union_confirmed": len(explicit["baseline"] | explicit["candidate"]),
        "paired_protection_observed": len(protected),
    }
    for mode in ("http", "auto"):
        pairs = collections.Counter()
        all_pairs = collections.Counter()
        full_deliveries = collections.Counter()
        refusal = collections.Counter()
        times = {"baseline": [], "candidate": []}
        paired_deltas = []
        for rank, measurements in results.items():
            if ("baseline", mode) not in measurements or (
                "candidate",
                mode,
            ) not in measurements:
                continue
            old, new = (measurements[v, mode] for v in times)
            full_deliveries["baseline"] += old[3]
            full_deliveries["candidate"] += new[3]
            a, b = old[0] == "success", new[0] == "success"
            outcome = (
                "both"
                if a and b
                else "baseline_only"
                if a
                else "candidate_only"
                if b
                else "neither"
            )
            all_pairs[outcome] += 1
            if old[0] == "robots_denied" or new[0] == "robots_denied":
                refusal[
                    "both"
                    if old[0] == new[0]
                    else "baseline_only"
                    if old[0] == "robots_denied"
                    else "candidate_only"
                ] += 1
            # A different mode may have confirmed a denial and protected this pair.
            if any(r[0] == "robots_denied" for r in measurements.values()) or any(
                r[0] == "paired_protection" for r in (old, new)
            ):
                continue
            pairs[outcome] += 1
            if a and b:
                times["baseline"].append(old[1])
                times["candidate"].append(new[1])
                paired_deltas.append(new[1] - old[1])
            if a and not b:
                regressions[mode, new[2]] += 1
            elif b and not a:
                gains[mode, old[2]] += 1
        eligible = sum(pairs.values())
        diff = pairs["candidate_only"] - pairs["baseline_only"]
        delta = pct(diff, eligible)
        interval = paired_interval(
            pairs["candidate_only"], pairs["baseline_only"], eligible
        )
        lane = {
            "all_completed_pairs": all_pairs.total(),
            "all_paired": all_pairs,
            "all_delta_pp": pct(all_pairs["candidate_only"] - all_pairs["baseline_only"], all_pairs.total()),
            "eligible_completed_pairs": eligible,
            "paired": pairs,
            "explicit_robots_pairs": refusal,
            "delta_pp": delta,
            "paired_95ci_pp": interval,
            "both_success_paired_latency": {
                "pairs": len(paired_deltas),
                "candidate_faster": sum(delta < 0 for delta in paired_deltas),
                "equal": paired_deltas.count(0),
                "baseline_faster": sum(delta > 0 for delta in paired_deltas),
                "median_candidate_minus_baseline_ms": median(paired_deltas) if paired_deltas else None,
            },
        }
        for version, durations in times.items():
            hist = {
                o: c for (v, m, o), c in totals.items() if (v, m) == (version, mode)
            }
            count = sum(hist.values())
            latency = sorted(durations)
            lane[version] = {
                "completed": count,
                "all_paired_full_body_deliveries": full_deliveries[version],
                "all_paired_full_body_pct": pct(full_deliveries[version], all_pairs.total()),
                "all_paired_success_pct": pct(all_pairs["both"] + all_pairs[version + "_only"], all_pairs.total()),
                "pending": n - count,
                "outcomes": hist,
                "observed_success_pct": pct(hist.get("success", 0), count),
                "full_sample_success_pct": pct(hist.get("success", 0), n)
                if count == n
                else None,
                "own_eligible_observed_success_pct": pct(
                    hist.get("success", 0), count - hist.get("robots_denied", 0)
                ),
                "common_eligible_success_pct": pct(
                    pairs["both"] + pairs[version + "_only"], eligible
                ),
                "restricted_deliveries": limited_delivery[version, mode],
                "both_success_latency_ms": {
                    f"p{p}": latency[math.ceil(len(latency) * p / 100) - 1]
                    if latency
                    else None
                    for p in (50, 95)
                },
            }
        report["modes"][mode] = lane
    report["strata"] = [
        {"stratum": g + 1, "version": v, "mode": m, "outcome": o, "count": c}
        for (g, v, m, o), c in sorted(strata.items())
    ]
    report["failure_causes"] = [
        {
            "version": v,
            "mode": m,
            "outcome": o,
            "cause": r,
            "count": c,
            "examples": examples[v, m, o, r],
        }
        for (v, m, o, r), c in detail.most_common()
    ]
    report["gains_by_baseline_failure"] = [
        {"mode": m, "cause": r, "count": c} for (m, r), c in gains.most_common()
    ]
    report["regressions"] = [
        {"mode": m, "cause": r, "count": c} for (m, r), c in regressions.most_common()
    ]
    return report


def markdown(report):
    def rate(value):
        return "Pending" if value is None else f"{value:.2f}%"

    sites = report["robots_sites"]
    lines = [
        f"# {report['sites']:,} sites in the paired crawl benchmark",
        "",
        f"Completed {report['completed_cells']:,} of {report['planned_cells']:,} crawl attempts. At least one version confirmed a robots.txt denial on {sites['union_confirmed']:,} unique sites, and both versions confirmed a denial on {sites['both_confirmed']:,}. Paired protection was triggered on {sites['paired_protection_observed']:,} sites.",
        "",
        "| Mode | Eligible sites | Baseline success rate | Candidate success rate | Difference (pp) | Paired 95% interval (pp) |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for mode in ("auto", "http"):
        lane = report["modes"][mode]
        delta = lane["delta_pp"]
        diff = "Pending" if delta is None else f"{delta:+.2f}"
        ci = lane["paired_95ci_pp"]
        interval = "Pending" if ci is None else f"{ci[0]:+.2f} to {ci[1]:+.2f}"
        lines.append(
            f"| {mode.upper()} | {lane['eligible_completed_pairs']:,} | {rate(lane['baseline']['common_eligible_success_pct'])} | {rate(lane['candidate']['common_eligible_success_pct'])} | {diff} | {interval} |"
        )
    lines.extend(
        [
            "",
            "The table covers sites completed by both versions and excludes any site with a confirmed robots.txt denial or paired protection from either version.",
            "",
            "## All completed pairs and full-sample progress",
            "",
        ]
    )
    for mode, lane in report["modes"].items():
        lines.append(
            f"- {mode.upper()} had {lane['all_completed_pairs']:,} completed pairs, including denials. "
            f"The baseline success rate was {rate(lane['baseline']['all_paired_success_pct'])} "
            f"and the candidate success rate was {rate(lane['candidate']['all_paired_success_pct'])}. "
            f"The baseline delivered a complete nonempty body for {lane['baseline']['all_paired_full_body_deliveries']:,} sites "
            f"({rate(lane['baseline']['all_paired_full_body_pct'])}), "
            f"and the candidate did so for {lane['candidate']['all_paired_full_body_deliveries']:,} sites "
            f"({rate(lane['candidate']['all_paired_full_body_pct'])})."
        )
    auto = report["modes"]["auto"]
    for mode, lane in report["modes"].items():
        latency = lane["both_success_paired_latency"]
        difference = latency["median_candidate_minus_baseline_ms"]
        if difference is not None:
            lines.append(
                f"- {mode.upper()} had {latency['pairs']:,} eligible sites where both versions succeeded. "
                f"The candidate was faster on {latency['candidate_faster']:,} sites, the baseline on {latency['baseline_faster']:,}, "
                f"and {latency['equal']:,} were tied. The median per-site latency difference (candidate minus baseline) was {difference:+g} ms."
            )
    for key, label in (("baseline", "Baseline"), ("candidate", "Candidate")):
        lane = auto[key]
        lines.append(
            f"- {label} succeeded on {lane['outcomes'].get('success', 0):,} sites, for a full-sample success rate of {rate(lane['full_sample_success_pct'])}. {lane['pending']:,} sites are pending."
        )
    lines.extend(
        [
            "",
            "## Remaining candidate failures in Auto mode",
            "",
            "| Stage or category | Cause | Sites |",
            "|---|---|---:|",
        ]
    )
    for item in report["failure_causes"]:
        if (
            item["version"] != "candidate"
            or item["mode"] != "auto"
            or item["outcome"] in ("robots_denied", "paired_protection")
        ):
            continue
        lines.append(f"| {item['outcome']} | {item['cause']} | {item['count']:,} |")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--pilot", action="store_true")
    args = parser.parse_args()
    print(json.dumps(analyze(args.manifest, args.folder, args.pilot), indent=2))
