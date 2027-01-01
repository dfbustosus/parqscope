"""Unit tests for the typed Python parqscope SDK (stdlib unittest & pytest compatible)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List
from unittest import mock

# Allow running directly via `python3 -m unittest python/tests/test_sdk.py` from repo root.
PYTHON_PKG_ROOT = Path(__file__).resolve().parents[1]
if str(PYTHON_PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(PYTHON_PKG_ROOT))

import parqscope as ps  # noqa: E402
from parqscope import ParqscopeError, TraceResult, assert_gate_passes  # noqa: E402
from parqscope import api  # noqa: E402


def _sample_trace_raw() -> Dict[str, Any]:
    return {
        "schema_version": "1",
        "trace_id": "0123456789abcdef",
        "label": "sorted (duckdb)",
        "engine": {
            "name": "duckdb",
            "version": "2.0.1",
            "wall_time_ms": 42,
            "result_sha256": "446023b0de00" + "0" * 52,
            "exit_code": 0,
        },
        "analysis": {
            "total_bytes_downloaded": 251992,
            "unique_bytes_downloaded": 251992,
            "overlap_bytes": 0,
            "overlap_pct": 0.0,
            "http_request_count": 5,
            "full_get_count": 0,
            "serial_waves": 4,
            "projected_s3_rtt_ms": 80,
            "coalescing_gap_bytes": 1024,
            "row_group_pruning_pct": 93.8,
            "diagnostics": [
                {
                    "code": "TAIL_OVERREAD",
                    "severity": "info",
                    "title": "Speculative footer tail read",
                    "detail": "64 KiB tail",
                    "remediation": "Cache tail bytes",
                }
            ],
            "lakehouse": {
                "format": "iceberg",
                "metadata_request_count": 3,
                "metadata_waves": 3,
            },
        },
    }


class TestTraceResultParsing(unittest.TestCase):
    def test_parses_all_properties(self) -> None:
        raw = _sample_trace_raw()
        res = TraceResult(raw=raw)
        self.assertEqual(res.trace_id, "0123456789abcdef")
        self.assertEqual(res.total_bytes_downloaded, 251992)
        self.assertEqual(res.unique_bytes_downloaded, 251992)
        self.assertEqual(res.overlap_pct, 0.0)
        self.assertEqual(res.http_request_count, 5)
        self.assertEqual(res.full_get_count, 0)
        self.assertEqual(res.serial_waves, 4)
        self.assertEqual(res.projected_s3_rtt_ms, 80)
        self.assertEqual(res.coalescing_gap_bytes, 1024)
        self.assertAlmostEqual(res.row_group_pruning_pct, 93.8)
        self.assertEqual(len(res.diagnostics), 1)
        self.assertEqual(res.diagnostics[0]["code"], "TAIL_OVERREAD")
        self.assertEqual(res.lakehouse["format"], "iceberg")
        self.assertEqual(res.wall_time_ms, 42)
        self.assertTrue(res.result_sha256.startswith("446023b0de00"))

    def test_optional_fields_default_cleanly(self) -> None:
        minimal = {
            "trace_id": "abc12345",
            "analysis": {
                "total_bytes_downloaded": 100,
                "unique_bytes_downloaded": 100,
                "overlap_pct": 0.0,
                "http_request_count": 2,
                "row_group_pruning_pct": 50.0,
            },
        }
        res = TraceResult(raw=minimal)
        self.assertEqual(res.serial_waves, 0)
        self.assertEqual(res.projected_s3_rtt_ms, 0)
        self.assertEqual(res.coalescing_gap_bytes, 0)
        self.assertEqual(res.diagnostics, [])
        self.assertIsNone(res.lakehouse)
        self.assertEqual(res.wall_time_ms, 0)
        self.assertIsNone(res.result_sha256)


class TestAssertGatePasses(unittest.TestCase):
    def test_passes_when_verdict_passed_true(self) -> None:
        assert_gate_passes({"passed": True, "exit_code": 0, "summary": "OK", "sarif": {}})

    def test_fails_with_bulleted_structured_checks(self) -> None:
        verdict = {
            "passed": False,
            "checks": [
                {"rule": "slo.max_overlap_pct", "passed": True, "message": "overlap 0.00%"},
                {
                    "rule": "slo.max_bytes_mib",
                    "passed": False,
                    "message": "downloaded 7.112 MiB (limit <= 1.000 MiB)",
                },
                {
                    "rule": "slo.min_pruning_pct",
                    "passed": False,
                    "message": "row-group pruning 0.0% (limit >= 85.0%)",
                },
            ],
        }
        with self.assertRaises(AssertionError) as ctx:
            assert_gate_passes(verdict)
        msg = str(ctx.exception)
        self.assertIn("parqscope CI gate failed:", msg)
        self.assertIn("  - slo.max_bytes_mib: downloaded 7.112 MiB", msg)
        self.assertIn("  - slo.min_pruning_pct: row-group pruning 0.0%", msg)
        self.assertNotIn("slo.max_overlap_pct", msg)

    def test_fails_with_bulleted_sarif_gate_errors(self) -> None:
        verdict = {
            "passed": False,
            "exit_code": 2,
            "summary": "",
            "sarif": {
                "version": "2.1.0",
                "runs": [
                    {
                        "results": [
                            {
                                "ruleId": "POOR_ROW_GROUP_PRUNING",
                                "level": "warning",
                                "message": {"text": "low pruning"},
                            },
                            {
                                "ruleId": "baseline.max_bytes_regression_pct",
                                "level": "error",
                                "message": {"text": "bytes delta +2600.00% (limit <= +15.00%)"},
                            },
                        ]
                    }
                ],
            },
        }
        with self.assertRaises(AssertionError) as ctx:
            assert_gate_passes(verdict)
        msg = str(ctx.exception)
        self.assertIn("  - baseline.max_bytes_regression_pct: bytes delta +2600.00%", msg)
        self.assertNotIn("POOR_ROW_GROUP_PRUNING", msg)

    def test_fails_with_summary_fail_lines_fallback(self) -> None:
        verdict = {
            "passed": False,
            "exit_code": 2,
            "summary": "CI Gate Verdict: FAILED\n  [PASS] slo.max_full_scans: 0\n  [FAIL] slo.max_bytes_mib: 5.0 MiB\n",
            "sarif": {},
        }
        with self.assertRaises(AssertionError) as ctx:
            assert_gate_passes(verdict)
        msg = str(ctx.exception)
        self.assertIn("  - [FAIL] slo.max_bytes_mib: 5.0 MiB", msg)
        self.assertNotIn("[PASS]", msg)


class TestCliInvocationBuilders(unittest.TestCase):
    def test_trace_builds_expected_cli_args(self) -> None:
        captured: List[List[str]] = []

        def fake_run(cmd: List[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            captured.append(cmd)
            out_idx = cmd.index("--json") + 1
            Path(cmd[out_idx]).write_text(json.dumps(_sample_trace_raw()), encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with mock.patch("parqscope.api.subprocess.run", side_effect=fake_run):
            res = ps.trace(
                "sales.parquet",
                "SELECT COUNT(*) FROM data WHERE event_date = 20250115",
                engine="duckdb",
                net_profile="s3-same-region",
                label="pr-candidate",
                slo="max_bytes_mib=1.0",
                fail_on_overlap=True,
                repeat=3,
                verify_results=True,
                binary="/usr/local/bin/parqscope",
            )

        self.assertEqual(res.total_bytes_downloaded, 251992)
        cmd = captured[0]
        self.assertEqual(cmd[:3], ["/usr/local/bin/parqscope", "run", "sales.parquet"])
        self.assertIn("--engine", cmd)
        self.assertEqual(cmd[cmd.index("--engine") + 1], "duckdb")
        self.assertEqual(cmd[cmd.index("--net-profile") + 1], "s3-same-region")
        self.assertEqual(cmd[cmd.index("--repeat") + 1], "3")
        self.assertEqual(cmd[cmd.index("--label") + 1], "pr-candidate")
        self.assertEqual(cmd[cmd.index("--slo") + 1], "max_bytes_mib=1.0")
        self.assertIn("--fail-on-overlap", cmd)
        self.assertIn("--verify-results", cmd)

    def test_optimize_builds_expected_cli_args_and_returns_json(self) -> None:
        captured: List[List[str]] = []
        fake_report = {
            "input_file": "shuffled.parquet",
            "inferred_sort_columns": ["event_date"],
            "recommended_index": 0,
            "candidates": [{"spec": {"name": "sorted(event_date)+pageidx+snappy"}, "bytes_saved": 7000000}],
            "cost_projections": [],
        }

        def fake_run(cmd: List[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            captured.append(cmd)
            out_idx = cmd.index("--json") + 1
            Path(cmd[out_idx]).write_text(json.dumps(fake_report), encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with mock.patch("parqscope.api.subprocess.run", side_effect=fake_run):
            report = ps.optimize(
                "shuffled.parquet",
                "SELECT SUM(amount) FROM data WHERE event_date = 20250115",
                engine="duckdb",
                sort_by=["event_date", "region"],
                codecs=["snappy", "lz4", "gzip"],
                row_group_rows=32768,
                bloom=True,
                queries_per_day=25000,
                repeat=5,
                net_profile="s3-cross-region",
                out="optimized.parquet",
                binary="/fake/parqscope",
            )

        self.assertEqual(report["recommended_index"], 0)
        cmd = captured[0]
        self.assertEqual(cmd[:3], ["/fake/parqscope", "optimize", "shuffled.parquet"])
        self.assertEqual(cmd[cmd.index("--engine") + 1], "duckdb")
        self.assertEqual(cmd[cmd.index("--sort-by") + 1], "event_date,region")
        self.assertEqual(cmd[cmd.index("--codecs") + 1], "snappy,lz4,gzip")
        self.assertEqual(cmd[cmd.index("--row-group-rows") + 1], "32768")
        self.assertIn("--bloom", cmd)
        self.assertEqual(cmd[cmd.index("--queries-per-day") + 1], "25000")
        self.assertEqual(cmd[cmd.index("--repeat") + 1], "5")
        self.assertEqual(cmd[cmd.index("--net-profile") + 1], "s3-cross-region")
        self.assertEqual(cmd[cmd.index("--out") + 1], "optimized.parquet")

    def test_optimize_workload_builds_expected_cli_args(self) -> None:
        captured: List[List[str]] = []

        def fake_run(cmd: List[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            captured.append(cmd)
            Path(cmd[cmd.index("--json") + 1]).write_text('{"recommended_index": null}', encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with mock.patch("parqscope.api.subprocess.run", side_effect=fake_run):
            report = ps.optimize_workload(
                "a.parquet", "queries.sql", engine="duckdb", codecs=["zstd"], out="b.parquet", binary="/fake/parqscope"
            )
        self.assertIsNone(report["recommended_index"])
        cmd = captured[0]
        self.assertEqual(cmd[:5], ["/fake/parqscope", "optimize", "a.parquet", "--workload", "queries.sql"])
        self.assertEqual(cmd[cmd.index("--codecs") + 1], "zstd")
        self.assertEqual(cmd[cmd.index("--out") + 1], "b.parquet")
        self.assertNotIn("--sort-by", cmd)
        self.assertNotIn("--repeat", cmd)
        self.assertNotIn("--query", cmd)

    def test_optimize_raises_parqscope_error_on_nonzero_exit(self) -> None:
        def fake_run(cmd: List[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="sort column missing")

        with mock.patch("parqscope.api.subprocess.run", side_effect=fake_run):
            with self.assertRaises(ParqscopeError) as ctx:
                ps.optimize("a.parquet", "SELECT 1", binary="/fake/parqscope")
        self.assertIn("sort column missing", str(ctx.exception))

    def test_demo_omits_engines_flag_for_auto_and_wraps_json_list(self) -> None:
        captured: List[List[str]] = []

        def fake_run(cmd: List[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            captured.append(cmd)
            out_idx = cmd.index("--json") + 1
            Path(cmd[out_idx]).write_text(json.dumps([_sample_trace_raw()]), encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with mock.patch("parqscope.api.subprocess.run", side_effect=fake_run):
            res_auto = ps.demo(rows=65536, row_group_rows=4096, engine="auto", binary="/fake/parqscope")
            res_explicit = ps.demo(rows=16384, row_group_rows=2048, engine="probe", binary="/fake/parqscope")

        self.assertIsInstance(res_auto, dict)
        self.assertEqual(len(res_auto["runs"]), 1)
        self.assertNotIn("--engines", captured[0])
        self.assertEqual(captured[0][captured[0].index("--rows") + 1], "65536")
        self.assertEqual(captured[0][captured[0].index("--row-group-rows") + 1], "4096")

        self.assertIn("--engines", captured[1])
        self.assertEqual(captured[1][captured[1].index("--engines") + 1], "probe")
        self.assertEqual(len(res_explicit["runs"]), 1)

    def test_compare_handles_exit_code_2_as_failed_verdict(self) -> None:
        captured: List[List[str]] = []

        def fake_run(cmd: List[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            captured.append(cmd)
            sarif_idx = cmd.index("--sarif") + 1
            Path(cmd[sarif_idx]).write_text(
                json.dumps(
                    {
                        "version": "2.1.0",
                        "runs": [
                            {
                                "results": [
                                    {
                                        "ruleId": "baseline.max_bytes_regression_pct",
                                        "level": "error",
                                        "message": {"text": "bytes delta +40.00% (limit <= +10.00%)"},
                                    }
                                ]
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            return subprocess.CompletedProcess(cmd, 2, stdout="CI Gate Verdict: FAILED\n", stderr="")

        with mock.patch("parqscope.api.subprocess.run", side_effect=fake_run):
            base = TraceResult(raw=_sample_trace_raw())
            cand = TraceResult(raw=_sample_trace_raw())
            verdict = ps.compare(
                base,
                cand,
                slo="max_overlap_pct=0",
                max_bytes_regression=10.0,
                max_requests_regression=20.0,
                fail_on_overlap=True,
                binary="/fake/parqscope",
            )

        self.assertFalse(verdict["passed"])
        self.assertEqual(verdict["exit_code"], 2)
        cmd = captured[0]
        self.assertEqual(cmd[cmd.index("--slo") + 1], "max_overlap_pct=0")
        self.assertEqual(cmd[cmd.index("--max-bytes-regression") + 1], "10.0")
        self.assertEqual(cmd[cmd.index("--max-requests-regression") + 1], "20.0")
        self.assertIn("--fail-on-overlap", cmd)
        with self.assertRaises(AssertionError):
            assert_gate_passes(verdict)

    def test_public_exports_include_parity_helpers(self) -> None:
        for sym in ("trace", "compare", "optimize", "demo", "doctor", "inspect", "assert_gate_passes"):
            self.assertIn(sym, ps.__all__)
            self.assertTrue(hasattr(ps, sym))


class FindBinaryTests(unittest.TestCase):
    LAUNCHER = b"#!/usr/bin/env python3\nimport sys\nfrom parqscope.cli import main\nsys.exit(main())\n"
    WINDOWS_LAUNCHER = b"MZ\x90\x00PK\x03\x04__main__.py from parqscope.cli import main"
    NATIVE = b"MZ\x7fELF native code"

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def install(self, directory: str, content: bytes) -> str:
        name = "parqscope.exe" if os.name == "nt" else "parqscope"
        path = self.root / directory / name
        path.parent.mkdir()
        path.write_bytes(content)
        path.chmod(0o755)
        return str(path)

    def find(self, *directories: str, version: str = api.__version__, **env: str) -> str:
        path = os.pathsep.join(str(self.root / d) for d in directories)
        with mock.patch.dict(os.environ, {"PATH": path, **env}), mock.patch.object(
            api, "_binary_version", return_value=version
        ), mock.patch.object(api, "_download_verified_binary", self.download):
            if "PARQSCOPE_BIN" not in env:
                os.environ.pop("PARQSCOPE_BIN", None)
            return api.find_binary()

    @staticmethod
    def download() -> str:
        return "downloaded"

    def test_never_returns_its_own_launcher(self) -> None:
        for i, launcher in enumerate((self.LAUNCHER, self.WINDOWS_LAUNCHER)):
            self.install(f"venv{i}", launcher)
            self.assertEqual(self.find(f"venv{i}"), "downloaded")

    def test_looks_past_its_launcher_for_a_native_binary(self) -> None:
        self.install("venv", self.LAUNCHER)
        native = self.install("native", self.NATIVE)
        self.assertEqual(os.path.normcase(self.find("venv", "native")), os.path.normcase(native))

    def test_other_version_on_path_is_only_a_fallback(self) -> None:
        native = self.install("native", self.NATIVE)
        self.assertEqual(self.find("native", version="0.0.1"), "downloaded")
        with mock.patch.object(self, "download", side_effect=OSError("offline")):
            found = self.find("native", version="0.0.1")
        self.assertEqual(os.path.normcase(found), os.path.normcase(native))

    def test_rejects_a_launcher_in_parqscope_bin(self) -> None:
        launcher = self.install("venv", self.LAUNCHER)
        with self.assertRaisesRegex(ParqscopeError, "native parqscope binary"):
            self.find(PARQSCOPE_BIN=launcher)

    @unittest.skipIf(os.name == "nt", "uses a POSIX console script")
    def test_console_script_does_not_start_itself(self) -> None:
        script = self.LAUNCHER.replace(b"/usr/bin/env python3", sys.executable.encode())
        launcher = self.install("venv", script)
        cached = self.root / "cache" / "parqscope" / f"v{api.__version__}" / "parqscope"
        cached.parent.mkdir(parents=True)
        cached.write_text('#!/bin/sh\necho "native $1"\n', encoding="utf-8")
        cached.chmod(0o755)
        env = {
            "PATH": str(Path(launcher).parent),
            "PYTHONPATH": str(PYTHON_PKG_ROOT),
            "XDG_CACHE_HOME": str(self.root / "cache"),
        }
        proc = subprocess.run(
            [launcher, "--version"], env=env, capture_output=True, text=True, timeout=30
        )
        self.assertEqual(proc.stdout, "native --version\n", proc.stderr)


if __name__ == "__main__":
    unittest.main()
