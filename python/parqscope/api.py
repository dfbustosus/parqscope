"""Typed Python API wrapping the native parqscope binary."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import shutil
import stat
import subprocess
import tarfile
import tempfile
import urllib.request
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

__version__ = "0.1.0"
_REPO = "dfbustosus/parqscope"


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
    def serial_waves(self) -> int:
        return int(self.raw["analysis"].get("serial_waves", 0))

    @property
    def projected_s3_rtt_ms(self) -> int:
        return int(self.raw["analysis"].get("projected_s3_rtt_ms", 0))

    @property
    def coalescing_gap_bytes(self) -> int:
        return int(self.raw["analysis"].get("coalescing_gap_bytes", 0))

    @property
    def row_group_pruning_pct(self) -> float:
        return float(self.raw["analysis"]["row_group_pruning_pct"])

    @property
    def diagnostics(self) -> List[Dict[str, Any]]:
        return list(self.raw["analysis"].get("diagnostics", []))

    @property
    def wall_time_ms(self) -> int:
        return int(self.raw.get("engine", {}).get("wall_time_ms", 0))

    @property
    def result_sha256(self) -> Optional[str]:
        val = self.raw.get("engine", {}).get("result_sha256")
        return str(val) if val is not None else None


def _detect_target() -> tuple[str, str]:
    sys_name = platform.system().lower()
    arch = platform.machine().lower()
    if sys_name == "darwin":
        if arch in ("arm64", "aarch64"):
            return "aarch64-apple-darwin", "tar.gz"
        if arch in ("x86_64", "amd64"):
            return "x86_64-apple-darwin", "tar.gz"
    elif sys_name == "linux":
        if arch in ("x86_64", "amd64"):
            return "x86_64-unknown-linux-musl", "tar.gz"
        if arch in ("aarch64", "arm64"):
            return "aarch64-unknown-linux-musl", "tar.gz"
    elif sys_name == "windows":
        if arch in ("x86_64", "amd64"):
            return "x86_64-pc-windows-msvc", "zip"
    raise ParqscopeError(f"Unsupported platform for automatic parqscope download: {sys_name}/{arch}")


def _cache_dir() -> Path:
    base = os.environ.get("XDG_CACHE_HOME")
    if base:
        return Path(base) / "parqscope" / f"v{__version__}"
    return Path.home() / ".cache" / "parqscope" / f"v{__version__}"


def _download_verified_binary() -> str:
    target, ext = _detect_target()
    bin_name = "parqscope.exe" if ext == "zip" else "parqscope"
    dest_dir = _cache_dir()
    dest_bin = dest_dir / bin_name
    if dest_bin.is_file():
        return str(dest_bin)

    tag = f"v{__version__}"
    archive_name = f"parqscope-{tag}-{target}.{ext}"
    base_url = f"https://github.com/{_REPO}/releases/download/{tag}"

    dest_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="parqscope-dl-") as tmpdir:
        tmp = Path(tmpdir)
        sums_path = tmp / "SHA256SUMS"
        archive_path = tmp / archive_name
        urllib.request.urlretrieve(f"{base_url}/SHA256SUMS", sums_path)
        urllib.request.urlretrieve(f"{base_url}/{archive_name}", archive_path)

        expected = None
        for line in sums_path.read_text(encoding="utf-8").splitlines():
            parts = line.strip().split()
            if len(parts) == 2 and parts[1].lstrip("*") == archive_name:
                expected = parts[0].lower()
                break
        if not expected:
            raise ParqscopeError(f"SHA256SUMS missing entry for {archive_name}")

        actual = hashlib.sha256(archive_path.read_bytes()).hexdigest().lower()
        if actual != expected:
            raise ParqscopeError(
                f"SHA-256 mismatch for {archive_name}: expected {expected}, got {actual}"
            )

        if ext == "zip":
            with zipfile.ZipFile(archive_path) as zf:
                zf.extract(bin_name, tmp)
        else:
            with tarfile.open(archive_path, "r:gz") as tf:
                if hasattr(tarfile, "data_filter"):
                    tf.extract(bin_name, tmp, filter="data")
                else:
                    tf.extract(bin_name, tmp)

        extracted = tmp / bin_name
        shutil.copy2(extracted, dest_bin)
        if ext != "zip":
            dest_bin.chmod(dest_bin.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

    return str(dest_bin)


def find_binary() -> str:
    """Locates the bundled, PATH-installed, or auto-downloaded `parqscope` binary."""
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
    try:
        return _download_verified_binary()
    except Exception as exc:
        raise ParqscopeError(
            f"parqscope binary not found and automatic download failed ({exc}). "
            "Install via `brew install dfbustosus/tap/parqscope`, "
            "`cargo install parqscope`, or set PARQSCOPE_BIN."
        ) from exc


def doctor() -> Dict[str, Any]:
    """Discovers locally installed query engines and versions."""
    binary = find_binary()
    proc = subprocess.run(
        [binary, "doctor", "--json"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise ParqscopeError(proc.stderr.strip() or f"parqscope doctor exited {proc.returncode}")
    return json.loads(proc.stdout)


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
    fail_on_overlap: bool = False,
    repeat: int = 1,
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
            "--repeat",
            str(max(1, int(repeat))),
            "--json",
            str(out_json),
        ]
        if label:
            cmd.extend(["--label", label])
        if slo:
            cmd.extend(["--slo", slo])
        if fail_on_overlap:
            cmd.append("--fail-on-overlap")
        if verify_results:
            cmd.append("--verify-results")
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise ParqscopeError(proc.stderr.strip() or f"parqscope run exited {proc.returncode}")
        data = json.loads(out_json.read_text(encoding="utf-8"))
        if isinstance(data, list):
            data = data[0]
        return TraceResult(raw=data)


def compare(
    baseline: Union[str, Path, TraceResult],
    candidate: Union[str, Path, TraceResult],
    *,
    slo: Optional[str] = None,
    max_bytes_regression: Optional[float] = None,
    max_requests_regression: Optional[float] = None,
    fail_on_overlap: bool = False,
) -> Dict[str, Any]:
    """Compares two traces (paths or :class:`TraceResult` objects) and evaluates optional gates."""
    binary = find_binary()
    with tempfile.TemporaryDirectory(prefix="parqscope-cmp-") as tmpdir:
        tmp = Path(tmpdir)
        if isinstance(baseline, TraceResult):
            base_path = tmp / "baseline.json"
            base_path.write_text(json.dumps(baseline.raw), encoding="utf-8")
        else:
            base_path = Path(baseline)
        if isinstance(candidate, TraceResult):
            cand_path = tmp / "candidate.json"
            cand_path.write_text(json.dumps(candidate.raw), encoding="utf-8")
        else:
            cand_path = Path(candidate)

        sarif_path = tmp / "compare.sarif"
        cmd = [binary, "compare", str(base_path), str(cand_path), "--sarif", str(sarif_path)]
        if slo:
            cmd.extend(["--slo", slo])
        if max_bytes_regression is not None:
            cmd.extend(["--max-bytes-regression", str(max_bytes_regression)])
        if max_requests_regression is not None:
            cmd.extend(["--max-requests-regression", str(max_requests_regression)])
        if fail_on_overlap:
            cmd.append("--fail-on-overlap")

        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if proc.returncode not in (0, 2):
            raise ParqscopeError(
                proc.stderr.strip() or f"parqscope compare exited {proc.returncode}"
            )
        sarif = json.loads(sarif_path.read_text(encoding="utf-8")) if sarif_path.is_file() else {}
        return {
            "passed": proc.returncode == 0,
            "exit_code": proc.returncode,
            "summary": proc.stdout,
            "sarif": sarif,
        }
