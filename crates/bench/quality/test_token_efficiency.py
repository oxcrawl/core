import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from token_efficiency import measure


class TokenEfficiencyTests(unittest.TestCase):
    def test_shared_content_evidence_and_complete_source_are_required(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            rows = []
            for name in ("same", "fit_only", "wire_cap", "noise"):
                url = f"https://example.test/{name}"
                rows.append({
                    "id": name, "url": url, "mode": "auto", "control": False,
                    "baseline": {"content_evidence": "verified"},
                    "candidate": {"content_evidence": "failed" if name == "noise" else "verified"},
                })
                for label in ("baseline", "candidate"):
                    folder = root / label / name / "auto"
                    folder.mkdir(parents=True)
                    capped = name in ("fit_only", "wire_cap") and label == "candidate"
                    (folder / "result.json").write_text(json.dumps({
                        "url": url, "success": True, "html": "12345678",
                        "markdown": {"raw_markdown": "1234" if label == "baseline" else "12"},
                        "content_quality": {"input_format": "html", "truncated": capped,
                                            "warnings": ["fit_html_truncated"] if capped else []},
                        "response_headers": [["x-crawl4rs-truncated", "1"]]
                        if capped and name == "wire_cap" else [],
                    }))
            score = {"capture_complete": True, "comparison_valid": True, "rows": rows}
            measurements = measure(root, score, len)
        actual = measurements["groups"]["auto"]
        self.assertEqual(actual["matched_pages"], 2)
        self.assertEqual(actual["baseline"]["weighted_reduction"], .5)
        self.assertEqual(actual["candidate"]["weighted_reduction"], .75)
        self.assertEqual(measurements["excluded_pairs"], {
            "truncated_content": 1, "content_checks_not_verified_in_both": 1,
        })

    def test_incomplete_score_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "completed paired acquisition"):
            measure(Path("."), {"comparison_valid": True, "capture_complete": False}, len)
