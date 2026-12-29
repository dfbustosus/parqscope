"""Drop-in pytest Parquet HTTP egress regression gate using the parqscope Python SDK.

Run with:
    pytest examples/pytest_gate.py -v

Set PARQSCOPE_DATA_PATH and PARQSCOPE_BASELINE_JSON to gate your own dataset,
or run with defaults to verify a generated synthetic sorted Parquet fixture.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

import parqscope as ps

QUERY = (
    "SELECT COUNT(*) AS cnt, SUM(amount) AS total_amount "
    "FROM data WHERE event_date = 20250115"
)

SLO_POLICY = (
    "max_bytes_mib=1.0,"
    "max_http_requests=15,"
    "max_overlap_pct=0,"
    "min_pruning_pct=85,"
    "max_full_scans=0,"
    "max_serial_waves=6"
)


@pytest.fixture(scope="module")
def dataset_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Uses PARQSCOPE_DATA_PATH if provided, otherwise creates a deterministic sorted Parquet file."""
    override = os.environ.get("PARQSCOPE_DATA_PATH")
    if override:
        return Path(override)

    # Fallback: run a tiny built-in demo check or synthesize a Parquet fixture via the CLI.
    import subprocess

    out = tmp_path_factory.mktemp("parqscope") / "sales_sorted.parquet"
    subprocess.run(
        [
            ps.api.find_binary(),
            "synth",
            str(out),
            "--layout",
            "sorted",
            "--rows",
            "65536",
            "--row-group-rows",
            "4096",
        ],
        check=True,
    )
    return out


def test_parquet_http_egress_slo_and_baseline_gate(dataset_path: Path) -> None:
    """Fails CI if a pipeline change drops sort order, introduces overlap, or regresses egress."""
    candidate = ps.trace(
        dataset_path,
        QUERY,
        engine=os.environ.get("PARQSCOPE_ENGINE", "auto"),
        net_profile="s3-same-region",
        label="pr-candidate",
        repeat=2,
        fail_on_overlap=True,
        verify_results=True,
    )

    assert candidate.overlap_pct == 0.0, f"Unexpected duplicate/overlapping bytes: {candidate.overlap_pct}%"
    assert candidate.full_get_count == 0, "Engine fell back to an unranged full-file GET 200!"

    baseline_env = os.environ.get("PARQSCOPE_BASELINE_JSON")
    baseline = Path(baseline_env) if baseline_env and Path(baseline_env).is_file() else candidate

    verdict = ps.compare(
        baseline,
        candidate,
        slo=SLO_POLICY,
        max_bytes_regression=15.0,
        max_requests_regression=25.0,
        fail_on_overlap=True,
    )
    ps.assert_gate_passes(verdict)
