"""Unit tests for the community leaderboard submission verifier."""

import unittest
from pathlib import Path

from scripts.verify_submission import verify_file, verify_submission_data


class TestLeaderboardSubmission(unittest.TestCase):
    def test_seeded_submissions_pass_verification(self) -> None:
        sub_dir = Path(__file__).resolve().parent.parent / "benchmarks" / "submissions"
        files = sorted(sub_dir.glob("*.json"))
        self.assertGreaterEqual(len(files), 2)
        for path in files:
            errors = verify_file(path)
            self.assertEqual(errors, [], f"unexpected errors for {path}: {errors}")

    def test_rejects_mismatched_result_hashes(self) -> None:
        bad = {
            "schema_version": "1",
            "suite": "sorted-vs-shuffled-1m",
            "contributor": "tester",
            "runs": [
                {
                    "engine": "duckdb",
                    "layout": "sorted",
                    "rows": 1000,
                    "row_groups_touched": 1,
                    "total_row_groups": 10,
                    "bytes_downloaded": 100,
                    "unique_bytes_downloaded": 100,
                    "http_requests": 2,
                    "overlap_pct": 0.0,
                    "row_group_pruning_pct": 90.0,
                    "result_sha256": "a" * 64,
                },
                {
                    "engine": "duckdb",
                    "layout": "shuffled",
                    "rows": 1000,
                    "row_groups_touched": 10,
                    "total_row_groups": 10,
                    "bytes_downloaded": 1000,
                    "unique_bytes_downloaded": 1000,
                    "http_requests": 10,
                    "overlap_pct": 0.0,
                    "row_group_pruning_pct": 0.0,
                    "result_sha256": "b" * 64,
                },
            ],
        }
        errors = verify_submission_data(bad)
        self.assertTrue(any("result_sha256 mismatch" in e for e in errors))

    def test_rejects_bad_pruning_math(self) -> None:
        bad = {
            "schema_version": "1",
            "suite": "sorted-vs-shuffled-1m",
            "contributor": "tester",
            "runs": [
                {
                    "engine": "polars",
                    "layout": "sorted",
                    "rows": 1000,
                    "row_groups_touched": 5,
                    "total_row_groups": 10,
                    "bytes_downloaded": 500,
                    "unique_bytes_downloaded": 500,
                    "http_requests": 5,
                    "overlap_pct": 0.0,
                    "row_group_pruning_pct": 95.0,
                }
            ],
        }
        errors = verify_submission_data(bad)
        self.assertTrue(any("row_group_pruning_pct" in e for e in errors))


if __name__ == "__main__":
    unittest.main()
