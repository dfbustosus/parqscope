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

        # A bare path is shorthand for inspect, and shuffled files must not look sorted
        bare = subprocess.run([binary, str(shuffled_pq), "--json"], capture_output=True, text=True, check=True)
        shuffled_col = next(c for c in json.loads(bare.stdout)["columns"] if c["name"] == "event_date")
        assert shuffled_col.get("boundary_order") == "UNORDERED"
        findings = subprocess.run([binary, str(sorted_pq)], capture_output=True, text=True, check=True)
        assert "Layout findings" in findings.stdout
        assert "parqscope run" in findings.stdout

        # An engine that cannot run must not discard the results of the others
        partial_json = tmp_path / "partial.json"
        partial = subprocess.run(
            [binary, "run", str(sorted_pq), "--query", query, "--engine", "probe,trino", "--json", str(partial_json)],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PARQSCOPE_TRINO_SERVER": "http://127.0.0.1:9"},
        )
        assert partial.returncode == 1, partial.stderr
        assert "trino failed" in partial.stderr
        assert json.loads(partial_json.read_text(encoding="utf-8"))["engine"]["name"] == "builtin-probe"

        # Verify SVG, JUnit, SARIF, PR comment artifacts exist and are well-formed
        assert "<svg" in card_svg.read_text(encoding="utf-8")
        assert "<testsuites>" in junit_xml.read_text(encoding="utf-8")
        # Verify SARIF rule IDs are unique, and PR comment includes causal waves
        sarif_doc = json.loads(sarif_json.read_text(encoding="utf-8"))
        assert sarif_doc["version"] == "2.1.0"
        rule_ids = [r["id"] for r in sarif_doc["runs"][0]["tool"]["driver"]["rules"]]
        assert len(rule_ids) == len(set(rule_ids)), f"duplicate SARIF rule IDs: {rule_ids}"
        pr_text = pr_md.read_text(encoding="utf-8")
        assert "<!-- parqscope-ci-gate -->" in pr_text
        assert "causal waves" in pr_text

        # Verify doctor --json, manpage, and headless view --card/--html export
        doc_proc = subprocess.run([binary, "doctor", "--json"], capture_output=True, text=True, check=True)
        doc_json = json.loads(doc_proc.stdout)
        assert any(e["kind"] == "builtin_probe" and e["available"] for e in doc_json["engines"])
        doc_text = subprocess.run([binary, "doctor"], capture_output=True, text=True, check=True)
        assert "parqscope demo --ui" in doc_text.stdout

        man_proc = subprocess.run([binary, "manpage"], capture_output=True, text=True, check=True)
        assert ".TH parqscope" in man_proc.stdout

        view_card = tmp_path / "view-card.svg"
        view_html = tmp_path / "view-report.html"
        subprocess.run(
            [binary, "view", str(sorted_json), str(shuffled_json), "--card", str(view_card), "--html", str(view_html)],
            check=True,
        )
        assert "<svg" in view_card.read_text(encoding="utf-8")
        view_html_text = view_html.read_text(encoding="utf-8")
        assert "Automated I/O Diagnostics" in view_html_text
        assert "probe-shuffled" in view_html_text

        # Verify init-ci scaffolds valid dfbustosus/parqscope action reference
        ci_dir = tmp_path / "ci-repo"
        ci_dir.mkdir()
        subprocess.run([binary, "init-ci", "--file", "data/sales.parquet"], cwd=ci_dir, check=True)
        ci_yml = (ci_dir / ".github" / "workflows" / "parqscope-gate.yml").read_text(encoding="utf-8")
        assert "dfbustosus/parqscope@v" in ci_yml
        assert "parqscope-action" not in ci_yml

        # 3. Verify CI regression gate exits with code 2 when shuffled regresses vs sorted
        cmp_html = tmp_path / "cmp.html"
        cmp_md = tmp_path / "cmp.md"
        gate_proc = subprocess.run(
            [
                binary,
                "compare",
                str(sorted_json),
                str(shuffled_json),
                "--max-bytes-regression",
                "10",
                "--html",
                str(cmp_html),
                "--markdown",
                str(cmp_md),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert gate_proc.returncode == 2, f"expected exit code 2, got {gate_proc.returncode}"
        assert "<svg" in cmp_html.read_text(encoding="utf-8")
        assert "S3 RTT" in cmp_md.read_text(encoding="utf-8")

        # 3a. Verify one layout is found for a whole workload, through the CLI and the Python SDK
        workload_sql = tmp_path / "queries.sql"
        workload_sql.write_text(
            f"-- name: by day\n-- weight: 3\n{query};\nSELECT COUNT(*) FROM data WHERE order_id = 900;\n",
            encoding="utf-8",
        )
        wl_json = tmp_path / "workload.json"
        wl_out = tmp_path / "workload.parquet"
        wl_cmd = [binary, "optimize", str(shuffled_pq), "--workload", str(workload_sql), "--engine", "probe"]
        subprocess.run([*wl_cmd, "--json", str(wl_json), "--out", str(wl_out)], capture_output=True, check=True)
        wl_doc = json.loads(wl_json.read_text(encoding="utf-8"))
        assert [q["name"] for q in wl_doc["queries"]] == ["by day", "q2"]
        assert wl_doc["recommended_index"] == 0 and wl_out.is_file()
        assert wl_doc["repeat"] == 3 and wl_doc["candidates"][0]["runs"] == 3
        assert wl_doc["candidates"][0]["weighted_bytes"] < wl_doc["baseline_weighted_bytes"]
        both = subprocess.run([*wl_cmd, "--query", query], capture_output=True, text=True, check=False)
        assert both.returncode == 2 and "cannot be used with" in both.stderr

        folder, combined = shuffled_pq.parent / "parts", shuffled_pq.parent / "combined.parquet"
        folder.mkdir()
        for name in ("a.parquet", "b.parquet"):
            (folder / name).write_bytes(shuffled_pq.read_bytes())
        folder_cmd = [binary, "optimize", str(folder), "--query", query, "--engine", "probe", "--out"]
        subprocess.run([*folder_cmd, str(combined)], capture_output=True, check=True)
        counted = subprocess.run([binary, "inspect", str(combined), "--json"], capture_output=True, check=True)
        assert json.loads(counted.stdout)["num_rows"] == 2 * 8192
        inside = subprocess.run([*folder_cmd, str(folder / "c.parquet")], capture_output=True, text=True, check=False)
        assert inside.returncode == 1 and "read twice" in inside.stderr

        # 3b. Verify counterfactual layout optimizer (`parqscope optimize`)
        opt_json = tmp_path / "optimize.json"
        opt_out = tmp_path / "optimized.parquet"
        opt_card = tmp_path / "optimize-card.svg"
        subprocess.run(
            [
                binary,
                "optimize",
                str(shuffled_pq),
                "--query",
                query,
                "--engine",
                "probe",
                "--codecs",
                "snappy,gzip",
                "--row-group-rows",
                "1024",
                "--queries-per-day",
                "10000",
                "--out",
                str(opt_out),
                "--json",
                str(opt_json),
                "--card",
                str(opt_card),
            ],
            check=True,
        )
        opt_data = json.loads(opt_json.read_text(encoding="utf-8"))
        assert opt_data["inferred_sort_columns"] == ["event_date"]
        assert len(opt_data["candidates"]) == 2
        assert opt_data["candidates"][0]["bytes_saved"] > 0
        assert opt_data["repeat"] == 3 and opt_data["candidates"][0]["runs"] == 3
        assert len(opt_data["cost_projections"]) == 5
        assert opt_out.is_file()
        assert "<svg" in opt_card.read_text(encoding="utf-8")

        # 4. Verify MCP stdio JSON-RPC handshake + parqscope_demo & parqscope_optimize tools
        mcp_req = (
            '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}\n'
            '{"jsonrpc":"2.0","id":2,"method":"tools/list"}\n'
            '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"parqscope_demo","arguments":{"rows":2048,"row_group_rows":512,"engine":"probe"}}}\n'
        )
        mcp_proc = subprocess.run(
            [binary, "--mcp"],
            input=mcp_req,
            capture_output=True,
            text=True,
            check=True,
        )
        mcp_lines = [json.loads(line) for line in mcp_proc.stdout.strip().splitlines()]
        assert len(mcp_lines) == 3
        assert mcp_lines[0]["result"]["serverInfo"]["name"] == "parqscope"
        assert len(mcp_lines[1]["result"]["tools"]) == 7
        tool_names = {t["name"] for t in mcp_lines[1]["result"]["tools"]}
        assert {"parqscope_optimize", "parqscope_optimize_workload"} <= tool_names
        assert mcp_lines[2]["result"]["isError"] is False

        # 5. Verify typed Python SDK (doctor, inspect, trace, compare)
        import parqscope as ps

        env = ps.doctor()
        assert "engines" in env
        meta = ps.inspect(sorted_pq)
        assert meta["num_rows"] == 8192
        res = ps.trace(sorted_pq, query, engine="probe", fail_on_overlap=True, repeat=2)
        assert res.total_bytes_downloaded == s_bytes
        assert res.serial_waves >= 1
        assert res.projected_s3_rtt_ms == res.serial_waves * 20
        assert isinstance(res.diagnostics, list)
        cmp_res = ps.compare(sorted_json, shuffled_json, max_bytes_regression=10.0)
        assert cmp_res["passed"] is False and cmp_res["exit_code"] == 2
        cmp_ok = ps.compare(res, res, max_bytes_regression=10.0, fail_on_overlap=True)
        assert cmp_ok["passed"] is True and cmp_ok["exit_code"] == 0

    print("contracts.py: all end-to-end CLI, schema, CI gate, MCP, and Python SDK checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
