import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from paired_acquisition import summarize, main


class PairedAcquisitionTests(unittest.TestCase):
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
