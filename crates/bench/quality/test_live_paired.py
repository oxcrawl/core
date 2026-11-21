import asyncio
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import live_paired as bench
import live_report


class BenchmarkTests(unittest.TestCase):
    def test_robots_timeout_uses_recorded_stage(self):
        for stage in ("publisher_admission", "fetch", "regional_policy_update", None):
            budget = "10s total budget" + (f", stage={stage}" if stage else "")
            row = {
                "category": "robots_unavailable",
                "error": f"robots.txt verification unavailable: robots.txt unavailable "
                         f"https://dns.example/robots.txt: fetch: robots acquisition "
                         f"deadline exceeded ({budget}) (attempts=1, redirects=0)",
            }
            expected = f"robots_timeout_{stage}" if stage else "timeout"
            self.assertEqual(live_report.classify_detail(row), expected)

    def test_only_rule_denials_are_explicit(self):
        for code, err, status, expected in [
            ("robots_denied", "Access denied by robots.txt", 403, "robots_denied"),
            (
                "robots_unavailable",
                "robots.txt returned HTTP 418",
                503,
                "robots_unavailable",
            ),
            (
                "robots_unavailable",
                "policy denied: paired robots protection",
                503,
                "paired_protection",
            ),
            ("access_restricted", "HTTP access denied", 403, "access_restriction"),
            (None, "host is in a Cloudflare/access-restriction cooldown (1788s remaining)", 403, "access_restriction"),
            (None, "http status 429", 429, "rate_limit"),
            (None, "", 200, "empty_markdown"),
        ]:
            row = {
                "execution": {"error_code": code},
                "error": err,
                "status": status,
                "ok": status == 200,
                "markdown_bytes": 0,
            }
            self.assertEqual(bench.category(row), expected)

    def test_empty_markdown_uses_actual_engine_and_completed_extraction(self):
        row = {"category": "empty_markdown", "error": ""}
        self.assertEqual(live_report.classify_detail(row), "empty_markdown")
        for mode in ("browser", "http"):
            row["execution"] = {"actual_mode": mode, "extraction": "succeeded"}
            self.assertEqual(live_report.classify_detail(row), f"empty_after_{mode}_extraction")
        row["execution"]["extraction"] = "not_started"
        self.assertEqual(live_report.classify_detail(row), "empty_markdown")

    def test_denial_stage_requires_recorded_evidence(self):
        target = "https://other.test/page"
        denied = {"error": "robots.txt denied " + target, "url": target, "status": None}
        row = {"category": "robots_denied", "error": "Access denied by robots.txt"}
        self.assertEqual(live_report.classify_detail(row), "robots_denied")
        row["execution"] = {"attempts": []}
        self.assertEqual(live_report.classify_detail(row), "robots_denied_at_entry")
        row["execution"]["attempts"] = [{"status": 301}, denied]
        self.assertEqual(live_report.classify_detail(row), "robots_denied_after_redirect")
        row["execution"]["attempts"][0]["status"] = 200
        self.assertEqual(live_report.classify_detail(row), "robots_denied")

    def test_historical_cooldown_keeps_distinct_cause(self):
        row = {"category": "http_error", "status": 403, "error": "host is in a Cloudflare/access-restriction cooldown (1788s remaining)"}
        self.assertEqual(live_report.classify_detail(row), "access_cooldown")

    def test_dns_response_and_receive_failures_remain_distinct(self):
        for detail, expected in [
            ("DNS resolver returned rcode=2 for AAAA", "dns_servfail"),
            ("DNS resolver returned rcode=3 for A", "dns_nxdomain"),
            ("DNS resolver returned rcode=5 for A", "dns_refused"),
            ("DNS resolver returned rcode=30 for A", "dns_rcode_30"),
            ("DNS address bound exceeded", "dns_address_limit"),
            ("DNS receive failed (A_received=false, AAAA_received=false)", "dns_neither_reply"),
        ]:
            with self.subTest(detail=detail):
                row = {"category": "robots_unavailable", "error": "system DNS resolution failed: " + detail}
                self.assertEqual(live_report.classify_detail(row), expected)

    def test_report_pairs_denials_and_keeps_pending_visible(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            manifest = folder / "sites.csv"
            manifest.write_text("1,first.test\n100001,second.test\n200001,third.test\n")
            (folder / "provenance.json").write_text(
                json.dumps(
                    {"manifest": hashlib.sha256(manifest.read_bytes()).hexdigest()}
                )
            )
            db = bench.database(folder)
            for rank, outcomes in [
                (1, ("robots_denied", "paired_protection")),
                (100001, ("dns", "success")),
            ]:
                for version, category in zip(("baseline", "candidate"), outcomes):
                    row = {
                        "error": "",
                        "elapsed_ms": 10,
                        "category": category,
                        "status": None,
                    }
                    db.execute(
                        "insert into runs values(?,?,?,?)",
                        (rank, version, "auto", json.dumps(row)),
                    )
            db.commit()
            db.close()
            report = live_report.analyze(manifest, folder)
            self.assertEqual(report["pending_cells"], 8)
            auto = report["modes"]["auto"]
            self.assertEqual(auto["explicit_robots_pairs"]["baseline_only"], 1)
            self.assertEqual(auto["all_completed_pairs"], 2)
            self.assertEqual(auto["candidate"]["all_paired_success_pct"], 50)
            self.assertEqual(auto["all_delta_pp"], 50)
            self.assertEqual(auto["delta_pp"], 100)
            self.assertIsNone(report["modes"]["http"]["all_delta_pp"])
            self.assertEqual(auto["eligible_completed_pairs"], 1)
            self.assertEqual(auto["paired"]["candidate_only"], 1)
            self.assertIsNone(auto["candidate"]["full_sample_success_pct"])

    def test_interrupted_worker_resumes_without_repeating_completed_cells(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = root / "sites.csv"
            manifest.write_text("1,first.test\n2,second.test\n")
            output = root / "run"
            bins = [root / "old", root / "new"]
            marker = root / "failed-once"
            fake = """#!/usr/bin/env python3
import json,sys,os
from pathlib import Path
print("ready",flush=True)
for line in sys.stdin:
    job=json.loads(line)
    if job["url"].endswith("second.test/") and not Path(MARKER).exists():
        Path(MARKER).touch()
        os._exit(3)
    print(json.dumps(dict(id=job["id"],ok=True,markdown_bytes=1,error="",status=200,elapsed_ms=1)),flush=True)
"""
            for i, binary in enumerate(bins):
                binary.write_text(
                    fake.replace("MARKER", repr(str(marker))) + f"# version {i}\n"
                )
                binary.chmod(0o755)
            args = SimpleNamespace(
                folder=output,
                baseline=bins[0],
                candidate=bins[1],
                jobs=1,
                limit=2,
                manifest=manifest,
            )
            with self.assertRaises(RuntimeError):
                asyncio.run(bench.run(args))
            db = bench.database(output)
            before = db.execute(
                "select rank,version,mode,rowid from runs where rank=1 order by rowid"
            ).fetchall()
            self.assertEqual(len(before), 4)
            db.close()
            asyncio.run(bench.run(args))
            db = bench.database(output)
            self.assertEqual(db.execute("select count(*) from runs").fetchone()[0], 8)
            self.assertEqual(db.execute("select count(*) from active").fetchone()[0], 0)
            self.assertEqual(
                db.execute("select sum(count) from interruptions").fetchone()[0], 1
            )
            self.assertEqual(
                before,
                db.execute(
                    "select rank,version,mode,rowid from runs where rank=1 order by rowid"
                ).fetchall(),
            )
            db.close()

    def test_shared_pacing_and_refusal_survive_restart(self):
        async def fixture(folder):
            db = bench.database(folder)
            sock = str(folder / "budget.sock")
            server = await asyncio.start_unix_server(
                lambda r, w: bench.budget(r, w, db), sock
            )

            async def call(op, key, ms=0):
                r, w = await asyncio.open_unix_connection(sock)
                w.write((json.dumps([op, key, ms]) + "\n").encode())
                await w.drain()
                value = int(await r.readline())
                w.close()
                return value

            async with server:
                self.assertEqual(await call("slot", "https://example.test", 1000), 0)
                self.assertGreater(await call("slot", "https://example.test", 1000), 0)
                await call("defer", "https://example.test", 60000)
                self.assertGreater(
                    await call("slot", "https://example.test", 1000), 59000
                )
                await call("deny", "https://example.test/private")
                self.assertEqual(
                    await call("denied", "https://example.test/private"), 1
                )
                self.assertEqual(await call("denied", "https://example.test/public"), 0)
            db.close()
            db = bench.database(folder)
            self.assertEqual(
                db.execute("select count(*) from blocked").fetchone()[0], 1
            )
            db.close()

        with tempfile.TemporaryDirectory() as tmp:
            asyncio.run(fixture(Path(tmp)))
