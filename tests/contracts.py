#!/usr/bin/env python3
"""End-to-end CLI, schema, CI gate, MCP stdio, and Python SDK contract suite."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "python"))


def find_bin() -> str:
    target_dir = os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target"))
    exe = "parqscope.exe" if os.name == "nt" else "parqscope"
    for profile in ("debug", "release"):
        candidate = Path(target_dir) / profile / exe
        if candidate.is_file():
            return str(candidate)
    raise RuntimeError("parqscope binary not built; run `cargo build` first")


def main() -> int:
    binary = find_bin()
    os.environ["PARQSCOPE_BIN"] = binary
    schema = json.loads((ROOT / "docs" / "schema.json").read_text(encoding="utf-8"))

    with tempfile.TemporaryDirectory(prefix="parqscope-contracts-") as tmp:
        tmp_path = Path(tmp)
        sorted_pq = tmp_path / "sorted.parquet"
        shuffled_pq = tmp_path / "shuffled.parquet"
        sorted_json = tmp_path / "sorted.json"
        shuffled_json = tmp_path / "shuffled.json"
        card_svg = tmp_path / "card.svg"
        junit_xml = tmp_path / "gate.xml"
        sarif_json = tmp_path / "gate.sarif"
        pr_md = tmp_path / "pr.md"

        # 1. Generate synthetic sorted + shuffled Parquet files
        subprocess.run(
            [binary, "synth", str(sorted_pq), "--layout", "sorted", "--rows", "8192", "--row-group-rows", "1024"],
            check=True,
        )
        subprocess.run(
            [binary, "synth", str(shuffled_pq), "--layout", "shuffled", "--rows", "8192", "--row-group-rows", "1024"],
            check=True,
        )

        # 2. Run traced queries with all report exporters
        query = "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115"
        subprocess.run(
            [
                binary,
                "run",
                str(sorted_pq),
                "--query",
                query,
                "--engine",
                "probe",
                "--label",
                "probe-sorted",
                "--json",
                str(sorted_json),
                "--card",
                str(card_svg),
                "--junit",
                str(junit_xml),
                "--sarif",
                str(sarif_json),
                "--pr-comment",
                str(pr_md),
            ],
            check=True,
        )
        subprocess.run(
            [
                binary,
                "run",
                str(shuffled_pq),
                "--query",
                query,
                "--engine",
                "probe",
                "--label",
                "probe-shuffled",
                "--json",
                str(shuffled_json),
            ],
            check=True,
        )

        sorted_doc = json.loads(sorted_json.read_text(encoding="utf-8"))
        shuffled_doc = json.loads(shuffled_json.read_text(encoding="utf-8"))

        # Validate schema if jsonschema is installed
        try:
            import jsonschema

            jsonschema.validate(instance=sorted_doc, schema=schema)
            jsonschema.validate(instance=shuffled_doc, schema=schema)
        except ImportError:
            pass

        # Sorted must download strictly fewer bytes than shuffled!
        s_bytes = sorted_doc["analysis"]["total_bytes_downloaded"]
        u_bytes = shuffled_doc["analysis"]["total_bytes_downloaded"]
        assert s_bytes < u_bytes, f"expected sorted ({s_bytes}) < shuffled ({u_bytes})"
        assert sorted_doc["analysis"]["serial_waves"] >= 1
        assert sorted_doc["analysis"]["overlap_bytes"] == 0
        assert "coalescing_gap_bytes" in sorted_doc["analysis"]

        # Verify multi-engine + --repeat + --fail-on-overlap CLI workflow
        multi_json = tmp_path / "multi.json"
        subprocess.run(
            [
                binary,
                "run",
                str(sorted_pq),
                "--query",
                query,
                "--engine",
                "probe",
                "--engine",
                "probe",
                "--repeat",
                "2",
                "--fail-on-overlap",
                "--json",
                str(multi_json),
            ],
            check=True,
        )
        multi_doc = json.loads(multi_json.read_text(encoding="utf-8"))
        assert isinstance(multi_doc, list) and len(multi_doc) == 2

        # Verify static inspect --json surfaces ColumnIndex boundary_order
        insp = subprocess.run(
            [binary, "inspect", str(sorted_pq), "--json"],
            capture_output=True,
            text=True,
            check=True,
        )
        insp_doc = json.loads(insp.stdout)
        event_date_col = next(c for c in insp_doc["columns"] if c["name"] == "event_date")
        assert event_date_col.get("boundary_order") == "ASCENDING"

        # Verify SVG, JUnit, SARIF, PR comment artifacts exist and are well-formed
        assert "<svg" in card_svg.read_text(encoding="utf-8")
        assert "<testsuites>" in junit_xml.read_text(encoding="utf-8")
        assert json.loads(sarif_json.read_text(encoding="utf-8"))["version"] == "2.1.0"
        assert "<!-- parqscope-ci-gate -->" in pr_md.read_text(encoding="utf-8")

        # 3. Verify CI regression gate exits with code 2 when shuffled regresses vs sorted
        gate_proc = subprocess.run(
            [
                binary,
                "compare",
                str(sorted_json),
                str(shuffled_json),
                "--max-bytes-regression",
                "10",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert gate_proc.returncode == 2, f"expected exit code 2, got {gate_proc.returncode}"

        # 4. Verify MCP stdio JSON-RPC handshake
        mcp_req = (
            '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}\n'
            '{"jsonrpc":"2.0","id":2,"method":"tools/list"}\n'
        )
        mcp_proc = subprocess.run(
            [binary, "--mcp"],
            input=mcp_req,
            capture_output=True,
            text=True,
            check=True,
        )
        mcp_lines = [json.loads(line) for line in mcp_proc.stdout.strip().splitlines()]
        assert len(mcp_lines) == 2
        assert mcp_lines[0]["result"]["serverInfo"]["name"] == "parqscope"
        assert len(mcp_lines[1]["result"]["tools"]) == 4

        # 5. Verify typed Python SDK
        import parqscope as ps

        meta = ps.inspect(sorted_pq)
        assert meta["num_rows"] == 8192
        res = ps.trace(sorted_pq, query, engine="probe")
        assert res.total_bytes_downloaded == s_bytes

    print("contracts.py: all end-to-end CLI, schema, CI gate, MCP, and Python SDK checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
