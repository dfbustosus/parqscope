"""Typed Python API wrapping the native parqscope binary."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional, Union


class ParqscopeError(RuntimeError):
    """Raised when a parqscope CLI invocation fails."""


@dataclass(frozen=True)
class TraceResult:
    """Structured result returned by :func:`trace`."""

    raw: Dict[str, Any]

    @property
    def trace_id(self) -> str:
        return str(self.raw["trace_id"])

    @property
    def total_bytes_downloaded(self) -> int:
        return int(self.raw["analysis"]["total_bytes_downloaded"])

    @property
    def unique_bytes_downloaded(self) -> int:
        return int(self.raw["analysis"]["unique_bytes_downloaded"])

    @property
    def overlap_pct(self) -> float:
        return float(self.raw["analysis"]["overlap_pct"])

    @property
    def http_request_count(self) -> int:
        return int(self.raw["analysis"]["http_request_count"])

    @property
    def row_group_pruning_pct(self) -> float:
        return float(self.raw["analysis"]["row_group_pruning_pct"])


def find_binary() -> str:
    """Locates the bundled or PATH-installed `parqscope` binary."""
    env_bin = os.environ.get("PARQSCOPE_BIN")
    if env_bin and Path(env_bin).is_file():
        return env_bin
    bundled_name = "parqscope.exe" if os.name == "nt" else "parqscope"
    bundled = Path(__file__).resolve().parent / "bin" / bundled_name
    if bundled.is_file():
        return str(bundled)
    on_path = shutil.which("parqscope")
    if on_path:
        return on_path
    raise ParqscopeError(
        "parqscope binary not found. Install via `brew install dfbustosus/tap/parqscope`, "
        "`cargo install parqscope`, or set PARQSCOPE_BIN."
    )


def inspect(path: Union[str, Path]) -> Dict[str, Any]:
    """Decodes the structural Parquet byte-offset map of `path`."""
    binary = find_binary()
    proc = subprocess.run(
        [binary, "inspect", str(path), "--json"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise ParqscopeError(proc.stderr.strip() or f"parqscope inspect exited {proc.returncode}")
    return json.loads(proc.stdout)


def trace(
    path: Union[str, Path],
    query: str,
    *,
    engine: str = "auto",
    net_profile: str = "local",
    label: Optional[str] = None,
    slo: Optional[str] = None,
    verify_results: bool = True,
) -> TraceResult:
    """Runs a traced SQL query over HTTP Range requests and returns a :class:`TraceResult`."""
    binary = find_binary()
    with tempfile.TemporaryDirectory(prefix="parqscope-py-") as tmpdir:
        out_json = Path(tmpdir) / "trace.json"
        cmd = [
            binary,
            "run",
            str(path),
            "--query",
            query,
            "--engine",
            engine,
            "--net-profile",
            net_profile,
            "--json",
            str(out_json),
        ]
        if label:
            cmd.extend(["--label", label])
        if slo:
            cmd.extend(["--slo", slo])
        if verify_results:
            cmd.append("--verify-results")
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise ParqscopeError(proc.stderr.strip() or f"parqscope run exited {proc.returncode}")
        data = json.loads(out_json.read_text(encoding="utf-8"))
        return TraceResult(raw=data)
