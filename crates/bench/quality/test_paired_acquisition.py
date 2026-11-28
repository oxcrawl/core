import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from paired_acquisition import capture_site, summarize, main


class PairedAcquisitionTests(unittest.TestCase):
    def test_site_process_failure_preserves_completed_rows_and_runs_other_sites(self):
        source = """
import json, sys
from pathlib import Path

manifest, out, site, modes = sys.argv[1:]
for page in json.loads(Path(manifest).read_text()):
    if page['site'] != site:
        continue
    for mode in modes.split(','):
        path = Path(out) / page['id'] / mode
        path.mkdir(parents=True, exist_ok=True)
        result = path / 'result.json'
        if result.exists():
            continue
        if not (FAIL and site == 'first' and mode == 'auto' and not (Path(out).parent / 'resume').exists()):
            result.write_text(json.dumps({
                'success': True, 'markdown': {'raw_markdown': 'article body'}}))
        else:
            sys.exit(17)
"""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            manifest = root / "manifest.json"
            manifest.write_text(json.dumps([{"id": site, "site": site,
                "url": f"https://example.com/{site}"} for site in ("first", "other")]))
            for name, fails in [("baseline", True), ("candidate", False)]:
                binary = root / name
                binary.write_text(f"#!{sys.executable}\nFAIL = {fails!r}\n{source}")
                binary.chmod(0o700)
            output = root / "out"
            with patch("sys.argv", ["paired_acquisition.py", str(manifest),
                    str(root / "baseline"), str(root / "candidate"), str(output)]):
                with self.assertRaisesRegex(SystemExit, "capture failed"):
                    main()
            report = json.loads((output / "summary.json").read_text())
            self.assertFalse(report["capture_complete"])
            rows = {(r["id"], r["mode"]): r for r in report["rows"]}
            self.assertEqual(rows["first", "http"]["baseline"]["category"], "acquired")
            self.assertEqual(rows["first", "auto"]["baseline"]["category"], "capture_failed")
            self.assertIn("17", rows["first", "auto"]["baseline"]["error"])
            self.assertEqual(rows["other", "auto"]["baseline"]["category"], "acquired")
            self.assertEqual(rows["other", "auto"]["candidate"]["category"], "acquired")
            self.assertIsNone(report["groups"]["mainstream/auto"]["baseline"]["technical_failure_rate"])
            completed_result = output / "baseline" / "first" / "http" / "result.json"
            completed_mtime = completed_result.stat().st_mtime_ns
            (output / "resume").touch()
            with patch("sys.argv", ["paired_acquisition.py", str(manifest),
                    str(root / "baseline"), str(root / "candidate"), str(output)]):
                main()
            resumed = json.loads((output / "summary.json").read_text())
            self.assertTrue(resumed["capture_complete"])
            self.assertEqual(resumed["groups"]["mainstream/auto"]["baseline"]["technical_failure_rate"], 0)
            self.assertEqual(completed_result.stat().st_mtime_ns, completed_mtime)

    def test_timed_out_capture_stops_its_child_processes(self):
        source = """
import subprocess, sys, time
subprocess.Popen([sys.executable, '-c',
                  'import pathlib, sys, time; time.sleep(1); pathlib.Path(sys.argv[1]).touch()', sys.argv[1]])
print('started child', flush=True)
time.sleep(10)
"""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            marker = root / "late-child"
            with (root / "capture.log").open("w+") as log:
                with patch("paired_acquisition.SITE_TIMEOUT_SECONDS", .5):
                    error = capture_site([sys.executable, "-c", source, str(marker)], log)
                self.assertIn("deadline", error)
                log.seek(0)
                self.assertIn("started child", log.read())
            # Allow a surviving child to create its marker if group cleanup failed.
            import time
            time.sleep(1)
            self.assertFalse(marker.exists())

    def test_final_path_rejects_category_and_foreign_origin(self):
        page = {"id": "product", "url": "https://example.com/p/lamp/",
                "expected_final_path": "/p/lamp/", "markdown_contains_all": ["Desk lamp"]}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / "candidate" / "product" / "auto"
            directory.mkdir(parents=True)
            for url, text, evidence in [
                ("https://example.com/p/lamp/?track=1", "Desk lamp", "verified"),
                ("https://example.com/categories/", "Desk lamp", "failed"),
                ("https://other.test/p/lamp/", "Desk lamp", "failed"),
                ("https://example.com/p/lamp/", "Lighting", "failed"),
            ]:
                with self.subTest(url=url, text=text):
                    (directory / "result.json").write_text(json.dumps({"success": True,
                         "final_url": url, "markdown": {"raw_markdown": text}}))
                    row = summarize([page], root, ("candidate",))["rows"][1]["candidate"]
                    self.assertEqual(row["content_evidence"], evidence)
                    self.assertEqual(row["usable_after_content_checks"], evidence == "verified")

    def test_report_rejects_reusing_a_capture_id_for_another_url(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / "candidate" / "listing" / "http"
            directory.mkdir(parents=True)
            (directory / "site.json").write_text(json.dumps({"url": "https://example.com/retired"}))
            (directory / "result.json").write_text(json.dumps({"success": True}))
            with self.assertRaisesRegex(ValueError, "manifest URL differs from the captured URL"):
                summarize([{"id": "listing", "url": "https://example.com/replacement"}], root, ("candidate",))

    def test_identical_binaries_are_rejected_before_capture(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            manifest = root / "manifest.json"
            manifest.write_text("[]")
            binary = root / "binary"
            binary.write_bytes(b"same binary")
            with patch("sys.argv", ["paired_acquisition.py", str(manifest), str(binary), str(binary), str(root / "out")]):
                with self.assertRaisesRegex(SystemExit, "identical baseline/candidate"):
                    main()

    def test_empty_skipped_pending_and_controls_remain_in_denominators(self):
        pages = [{"id": name, "url": f"https://example.com/{name}", "role": role}
                 for name, role in [("good", "entry"), ("empty", "entry"),
                                    ("denied", "entry"), ("pending", "entry"), ("control", "control")]]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for label, duration in [("baseline", 100), ("candidate", 90)]:
                for page in pages:
                    if page["id"] == "pending":
                        continue
                    path = root / label / page["id"] / "auto"
                    path.mkdir(parents=True)
                    if page["id"] == "denied":
                        (path / "skipped.json").write_text(json.dumps({"reason": "robots denied"}))
                    else:
                        (path / "result.json").write_text(json.dumps({
                            "success": True,
                            "markdown": {"raw_markdown": "" if page["id"] == "empty" else "body"},
                            "execution": {"started_at_ms": 1, "finished_at_ms": 1 + duration},
                        }))
            report = summarize(pages, root)
            group = report["groups"]["mainstream/auto"]
            self.assertEqual(group["candidate"]["planned"], 4)
            self.assertEqual(group["candidate"]["usable_rate"], .25)
            self.assertEqual(group["candidate"]["both_success_p95_ms"], 90)
            self.assertEqual(group["baseline"]["both_success_p95_ms"], 100)
            self.assertEqual(group["candidate"]["categories"], {
                "acquired": 1, "empty_content": 1, "skipped_policy": 1, "pending": 1})
            self.assertEqual(report["groups"]["controls/auto"]["candidate"]["usable"], 1)

    def test_technical_metric_never_excludes_unknown_policy_or_network_failures(self):
        cases = [
            ("allowed", True, ""),
            ("denied", False, "Access denied by robots.txt"),
            ("unavailable", False, "robots.txt verification unavailable: timeout"),
            ("dns", False, "system DNS resolution failed"),
            ("deadlink", False, "http status 404"),
            ("restricted", False, "access restricted: Cloudflare access challenge"),
        ]
        pages = [{"id": name, "url": f"https://example.com/{name}"} for name, _, _ in cases]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name, success, error in cases:
                directory = root / "candidate" / name / "auto"
                directory.mkdir(parents=True)
                (directory / "result.json").write_text(json.dumps({
                    "url": f"https://example.com/{name}", "success": success, "error_message": error,
                    "markdown": {"raw_markdown": "body" if success else ""},
                    "execution": {"started_at_ms": 1, "finished_at_ms": 2}}))
            report = summarize(pages, root, labels_to_read=("candidate",))
            group = report["groups"]["mainstream/auto"]["candidate"]
            self.assertEqual(group["confirmed_refusals"], 2)
            self.assertEqual(group["technical_denominator"], 4)
            self.assertEqual(group["technical_failures"], 3)
            self.assertEqual(group["technical_failure_rate"], .75)
            self.assertFalse(group["technical_target_below_3pct_met"])
            self.assertIsNone(report["groups"]["mainstream/http"]["candidate"]["technical_failure_rate"])

    def test_content_evidence_tracks_navigation_errors_and_pending_separately(self):
        cases = [
            ("article", True, "British\n  MUSEUM", ["example article", "British Museum"]),
            ("navigation", True, "Home | About", ["British Museum"]),
            ("error", False, "British Museum", ["British Museum"]),
            ("skipped", None, "", ["British Museum"]),
            ("pending", None, "", ["British Museum"]),
            ("unannotated", True, "Home", None),
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            pages = []
            for name, success, markdown, markers in cases:
                page = {"id": name, "url": f"https://example.com/{name}"}
                if markers:
                    page["markdown_contains_any"] = markers
                pages.append(page)
                if name == "pending":
                    continue
                directory = root / "candidate" / name / "auto"
                directory.mkdir(parents=True)
                if name == "skipped":
                    (directory / "skipped.json").write_text(json.dumps({"reason": "Access denied by robots.txt"}))
                    continue
                (directory / "result.json").write_text(json.dumps({
                    "url": page["url"], "success": success, "markdown": {"raw_markdown": markdown},
                    "content_quality": {"warnings": ["structured_video_description"]}
                    if name in ("article", "error") else None,
                }))
            report = summarize(pages, root, ("candidate",))
            group = report["groups"]["mainstream/auto"]["candidate"]
            self.assertEqual(group["usable"], 3)
            self.assertEqual(group["usable_after_content_checks"], 2)
            self.assertEqual(group["usable_rate_after_content_checks"], 2 / 6)
            self.assertEqual(group["structured_video_descriptions"], 1)
            self.assertEqual(group["content_evidence"], {"planned": 5, "verified": 1, "failed": 3, "pending": 1})
            self.assertEqual([row["candidate"]["content_evidence"] for row in report["rows"] if row["mode"] == "auto"],
                             ["verified", "failed", "failed", "failed", "pending", None])

    def test_youtube_home_requires_a_video_link_instead_of_navigation(self):
        manifest = json.loads(Path(__file__).with_name("english-sites.json").read_text())
        page = next(page for page in manifest if page["id"] == "youtube-1")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / "candidate" / page["id"] / "auto"
            directory.mkdir(parents=True)
            for markdown, final_url, verified in [
                ("[Sign in](https://accounts.google.com/ServiceLogin)\n[Shorts](https://www.youtube.com/shorts)\nTry searching to get started.",
                 page["url"], False),
                ("[First video](https://www.youtube.com/watch?v=abcdefghijk)", page["url"], True),
                ("[First Short](https://www.youtube.com/shorts/abcdefghijk)", page["url"], True),
                ("[Another video](https://www.youtube.com/watch?v=abcdefghijk)",
                 "https://www.youtube.com/feed/trending", False),
            ]:
                with self.subTest(markdown=markdown, final_url=final_url):
                    (directory / "result.json").write_text(json.dumps({
                        "success": True, "final_url": final_url,
                        "markdown": {"raw_markdown": markdown},
                    }))
                    row = summarize([page], root, ("candidate",))["rows"][1]["candidate"]
                    self.assertTrue(row["usable"])
                    self.assertEqual(row["usable_after_content_checks"], verified)

    def test_verified_p95_requires_content_and_timings_from_both_versions(self):
        pages = [
            {"id": name, "url": f"https://example.com/{name}", "markdown_contains_any": ["Article"]}
            for name in ("paired", "marker_missing", "timing_missing")
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for label, duration in (("baseline", 100), ("candidate", 75)):
                for page in pages:
                    name = page["id"]
                    directory = root / label / name / "auto"
                    directory.mkdir(parents=True)
                    (directory / "result.json").write_text(json.dumps({
                        "success": True,
                        "markdown": {"raw_markdown": "Menu" if name == "marker_missing" and label == "candidate" else "Article"},
                        "execution": {} if name == "timing_missing" and label == "candidate"
                        else {"started_at_ms": 1, "finished_at_ms": 1 + (duration if name == "paired" else 900)},
                    }))
            group = summarize(pages, root)["groups"]["mainstream/auto"]
        self.assertEqual(group["baseline"]["both_content_verified_timed_count"], 1)
        self.assertEqual(group["baseline"]["both_content_verified_p95_ms"], 100)
        self.assertEqual(group["candidate"]["both_content_verified_p95_ms"], 75)

    def test_required_markers_reject_a_title_without_the_address(self):
        page = {
            "id": "museum",
            "url": "https://example.com/museum",
            "markdown_contains_all": ["British Museum", "Great Russell St"],
            "markdown_contains_any": ["London", "WC1B"],
        }
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for lane, markdown in (
                ("baseline", "# British Museum\n\nLondon"),
                ("candidate", "# British Museum\n\nGreat Russell Street, London"),
            ):
                directory = root / lane / page["id"] / "auto"
                directory.mkdir(parents=True)
                (directory / "result.json").write_text(json.dumps({
                    "url": page["url"], "success": True, "markdown": {"raw_markdown": markdown},
                }))
            scores = summarize([page], root)["groups"]["mainstream/auto"]
            self.assertEqual(scores["baseline"]["content_evidence"]["failed"], 1)
            self.assertEqual(scores["candidate"]["content_evidence"]["verified"], 1)
            self.assertEqual(scores["candidate"]["content_evidence"]["planned"], 1)

    def test_skipped_unknown_robots_still_fails_and_all_refused_cannot_pass(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            pages = [{"id": "denied", "url": "https://example.com/denied"},
                     {"id": "unknown", "url": "https://example.com/unknown"}]
            for page in pages:
                directory = root / "candidate" / page["id"] / "auto"
                directory.mkdir(parents=True)
                error = "Access denied by robots.txt" if page["id"] == "denied" else "robots.txt verification unavailable: timeout"
                (directory / "skipped.json").write_text(json.dumps({"reason": error}))
            group = summarize(pages, root, ("candidate",))["groups"]["mainstream/auto"]["candidate"]
            self.assertEqual((group["confirmed_refusals"], group["technical_denominator"], group["technical_failures"]), (1, 1, 1))
            self.assertEqual(group["technical_failure_rate"], 1)
            only_denied = summarize(pages[:1], root, ("candidate",))["groups"]["mainstream/auto"]["candidate"]
            self.assertIsNone(only_denied["technical_failure_rate"])
            self.assertIsNone(only_denied["technical_target_below_3pct_met"])


if __name__ == "__main__":
    unittest.main()
