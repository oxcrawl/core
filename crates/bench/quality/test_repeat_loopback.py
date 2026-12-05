import json
import subprocess
import unittest
from unittest.mock import patch

from repeat_loopback import run_trial, summarize


def run_report(throughput, fetch, process):
    return {
        "requested": 16,
        "verified": 16,
        "failed": 0,
        "invalid_content": 0,
        "missing": 0,
        "duplicate_or_unexpected": 0,
        "verified_pages_per_second": throughput,
        "verified_fetch_ms": {"p99": fetch},
        "verified_process_ms": {"p99": process},
    }


class RepeatLoopbackTests(unittest.TestCase):
    def test_summarizes_complete_trials_without_pooling_p99_samples(self):
        reports = [run_report(150, 6, 2), run_report(100, 8, 1), run_report(125, 10, 3)]
        completed = [subprocess.CompletedProcess([], 0, json.dumps(report), "") for report in reports]
        with patch("repeat_loopback.subprocess.run", side_effect=completed) as execute:
            trials = [run_trial("/tmp/bench", 16, 10) for _ in reports]
        self.assertEqual([trial["report"] for trial, _ in trials], reports)
        self.assertEqual(execute.call_args.kwargs["env"], {"OXCRAWL_ROBOTS_REDIS_URL": ""})
        self.assertEqual(summarize([sample for _, sample in trials]), {
            "verified_pages_per_second": {"min": 100, "median": 125, "max": 150},
            "fetch_p99_ms": {"min": 6, "median": 8, "max": 10},
            "processing_p99_ms": {"min": 1, "median": 2, "max": 3},
        })

    def test_keeps_failure_report_and_withholds_summary(self):
        failed = run_report(0, None, None) | {"verified": 0, "missing": 16}
        completed = subprocess.CompletedProcess([], 1, json.dumps(failed), "warmup failed")
        with patch("repeat_loopback.subprocess.run", return_value=completed):
            trial, sample = run_trial("/tmp/bench", 16, 10)
        self.assertEqual(trial["report"], failed)
        self.assertEqual(trial["stderr_tail"], "warmup failed")
        self.assertIsNone(summarize([sample]))

    def test_invalid_success_and_timeout_cannot_produce_a_summary(self):
        invalid = run_report(125, 10, 3) | {"invalid_content": 1}
        completed = subprocess.CompletedProcess([], 0, json.dumps(invalid), "")
        with patch("repeat_loopback.subprocess.run", return_value=completed):
            trial, sample = run_trial("/tmp/bench", 16, 10)
        self.assertIn("invalid_content", trial["error"])
        self.assertIsNone(sample)
        with patch("repeat_loopback.subprocess.run", side_effect=subprocess.TimeoutExpired([], 10)):
            trial, sample = run_trial("/tmp/bench", 16, 10)
        self.assertEqual(trial["error"], "benchmark exceeded 10 seconds")
        self.assertIsNone(sample)


if __name__ == "__main__":
    unittest.main()
