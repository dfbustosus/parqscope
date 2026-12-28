#!/usr/bin/env python3
"""Verifies community benchmark submissions under benchmarks/submissions/*.json."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, List

ALLOWED_SUITES = {
    "sorted-vs-shuffled-1m",
    "point-lookup-bloom",
    "wide-projection",
    "limit-early-stop",
    "nested-struct",
    "multi-file-partition",
}
HEX64 = re.compile(r"^[0-9a-f]{64}$")


def verify_submission_data(data: Dict[str, Any], source: str = "<memory>") -> List[str]:
    errors: List[str] = []
    if data.get("schema_version") != "1":
        errors.append(f"{source}: schema_version must be '1'")
    suite = data.get("suite")
    if suite not in ALLOWED_SUITES:
        errors.append(f"{source}: unknown suite '{suite}'")
    if not isinstance(data.get("contributor"), str) or not data["contributor"].strip():
        errors.append(f"{source}: contributor handle is required")
    runs = data.get("runs")
    if not isinstance(runs, list) or not runs:
        errors.append(f"{source}: runs must be a non-empty list")
        return errors

    result_hashes = set()
    for idx, run in enumerate(runs):
        prefix = f"{source}[run {idx}]"
        for field in (
            "engine",
            "layout",
            "rows",
            "row_groups_touched",
            "total_row_groups",
            "bytes_downloaded",
            "unique_bytes_downloaded",
            "http_requests",
            "overlap_pct",
            "row_group_pruning_pct",
        ):
            if field not in run:
                errors.append(f"{prefix}: missing field '{field}'")
        if errors:
            continue

        total_b = int(run["bytes_downloaded"])
        uniq_b = int(run["unique_bytes_downloaded"])
        if uniq_b > total_b or total_b < 0 or uniq_b < 0:
            errors.append(f"{prefix}: unique_bytes_downloaded ({uniq_b}) > bytes_downloaded ({total_b})")

        rgs_touched = int(run["row_groups_touched"])
        total_rgs = int(run["total_row_groups"])
        if total_rgs <= 0 or rgs_touched < 0 or rgs_touched > total_rgs:
            errors.append(f"{prefix}: invalid row group counts {rgs_touched}/{total_rgs}")
        else:
            expected_prune = ((total_rgs - rgs_touched) / total_rgs) * 100.0
            reported_prune = float(run["row_group_pruning_pct"])
            if abs(expected_prune - reported_prune) > 0.2:
                errors.append(
                    f"{prefix}: row_group_pruning_pct={reported_prune} does not match "
                    f"{rgs_touched}/{total_rgs} (expected {expected_prune:.1f})"
                )

        if total_b > 0:
            expected_ov = ((total_b - uniq_b) / total_b) * 100.0
            reported_ov = float(run["overlap_pct"])
            if abs(expected_ov - reported_ov) > 0.2:
                errors.append(
                    f"{prefix}: overlap_pct={reported_ov} inconsistent with bytes "
                    f"(expected {expected_ov:.2f})"
                )

        rhash = run.get("result_sha256")
        if rhash is not None:
            if not isinstance(rhash, str) or not HEX64.match(rhash):
                errors.append(f"{prefix}: invalid result_sha256 '{rhash}'")
            else:
                result_hashes.add(rhash)

    if len(result_hashes) > 1:
        errors.append(f"{source}: result_sha256 mismatch across runs ({len(result_hashes)} distinct hashes)")

    return errors


def verify_file(path: Path) -> List[str]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        return [f"{path}: failed to parse JSON: {exc}"]
    if not isinstance(data, dict):
        return [f"{path}: root must be a JSON object"]
    return verify_submission_data(data, str(path))


def main(argv: List[str]) -> int:
    if not argv:
        print("usage: verify_submission.py <submission.json>...", file=sys.stderr)
        return 2
    all_errors: List[str] = []
    for raw in argv:
        all_errors.extend(verify_file(Path(raw)))
    if all_errors:
        for err in all_errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    print(f"Verified {len(argv)} benchmark submission(s) successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
