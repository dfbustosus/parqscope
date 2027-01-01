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
from typing import Any, Dict, List, Optional, Sequence, Union

__version__ = "0.4.0"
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
    def full_get_count(self) -> int:
        return int(self.raw["analysis"].get("full_get_count", 0))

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
    def lakehouse(self) -> Optional[Dict[str, Any]]:
        val = self.raw["analysis"].get("lakehouse")
        return dict(val) if isinstance(val, dict) else None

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

        # Rename into place so an interrupted or concurrent first run never leaves a partial binary.
        staged = dest_dir / f".{bin_name}.{os.getpid()}"
        shutil.copy2(tmp / bin_name, staged)
        if ext != "zip":
            staged.chmod(staged.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        try:
            os.replace(staged, dest_bin)
        except OSError:
            # Windows refuses to replace a binary another process is already running.
            staged.unlink()
            if not dest_bin.is_file():
                raise

    return str(dest_bin)


def _is_python_launcher(path: str) -> bool:
    """Whether `path` is this package's own console script (or another script), not the CLI.

    `uvx` and virtual environments put that script first on PATH. Running it from here would
    start it again, forever.
    """
    try:
        content = Path(path).read_bytes()
    except OSError:
        return True
    # Windows launchers are executables that embed the script text.
    return content.startswith(b"#!") or b"parqscope.cli" in content


def _native_binary_on_path() -> Optional[str]:
    for directory in os.environ.get("PATH", "").split(os.pathsep):
        found = shutil.which("parqscope", path=directory) if directory else None
        if found and not _is_python_launcher(found):
            return found
    return None


def _binary_version(binary: str) -> Optional[str]:
    try:
        proc = subprocess.run(
            [binary, "--version"], capture_output=True, text=True, check=False, timeout=30
        )
    except (OSError, subprocess.SubprocessError):
        return None
    words = proc.stdout.split()
    return words[-1] if proc.returncode == 0 and words else None


def find_binary() -> str:
    """Locates the native `parqscope` binary.

    Tries `PARQSCOPE_BIN`, the bundled binary, a PATH install of this same version, then a
    verified download. Another version on PATH is used only when the download fails.
    """
    env_bin = os.environ.get("PARQSCOPE_BIN")
    if env_bin and Path(env_bin).is_file():
        if _is_python_launcher(env_bin):
            raise ParqscopeError(
                f"PARQSCOPE_BIN must be the native parqscope binary, not a script: {env_bin}"
            )
        return env_bin
    bundled_name = "parqscope.exe" if os.name == "nt" else "parqscope"
    bundled = Path(__file__).resolve().parent / "bin" / bundled_name
    if bundled.is_file():
        return str(bundled)
    on_path = _native_binary_on_path()
    if on_path and _binary_version(on_path) == __version__:
        return on_path
    try:
        return _download_verified_binary()
    except Exception as exc:
        if on_path:
            return on_path
        raise ParqscopeError(
            f"parqscope binary not found and automatic download failed ({exc}). "
            "Install via `brew install dfbustosus/tap/parqscope`, "
            "`cargo install parqscope`, or set PARQSCOPE_BIN."
        ) from exc


def _resolve_binary(binary: Optional[Union[str, Path]]) -> str:
    if binary is not None:
        return str(binary)
    return find_binary()


def _format_csv_arg(value: Union[str, Sequence[Any]]) -> str:
    if isinstance(value, str):
        return value
    return ",".join(str(item) for item in value)


def doctor(*, binary: Optional[Union[str, Path]] = None) -> Dict[str, Any]:
    """Discovers locally installed query engines and versions."""
    exe = _resolve_binary(binary)
    proc = subprocess.run(
        [exe, "doctor", "--json"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise ParqscopeError(proc.stderr.strip() or f"parqscope doctor exited {proc.returncode}")
    return json.loads(proc.stdout)


def inspect(
    path: Union[str, Path],
    *,
    binary: Optional[Union[str, Path]] = None,
) -> Dict[str, Any]:
    """Decodes the structural Parquet byte-offset map of `path`."""
    exe = _resolve_binary(binary)
    proc = subprocess.run(
        [exe, "inspect", str(path), "--json"],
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
    binary: Optional[Union[str, Path]] = None,
) -> TraceResult:
    """Runs a traced SQL query over HTTP Range requests and returns a :class:`TraceResult`."""
    exe = _resolve_binary(binary)
    with tempfile.TemporaryDirectory(prefix="parqscope-py-") as tmpdir:
        out_json = Path(tmpdir) / "trace.json"
        cmd = [
            exe,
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
    binary: Optional[Union[str, Path]] = None,
) -> Dict[str, Any]:
    """Compares two traces (paths or :class:`TraceResult` objects) and evaluates optional gates."""
    exe = _resolve_binary(binary)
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
        cmd = [exe, "compare", str(base_path), str(cand_path), "--sarif", str(sarif_path)]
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


def optimize(
    path: Union[str, Path],
    query: str,
    *,
    engine: str = "auto",
    cmd: Optional[str] = None,
    sort_by: Optional[Union[str, Sequence[str]]] = None,
    codecs: Optional[Union[str, Sequence[str]]] = None,
    row_group_rows: Optional[Union[int, Sequence[int]]] = None,
    bloom: bool = False,
    queries_per_day: int = 10000,
    repeat: Optional[int] = None,
    net_profile: str = "s3-same-region",
    out: Optional[Union[str, Path]] = None,
    binary: Optional[Union[str, Path]] = None,
) -> Dict[str, Any]:
    """Counterfactually optimizes Parquet physical layout and returns the JSON report.

    `repeat` is how often the original and every layout that could win are measured (default 3).
    Layouts are ranked by their worst run, because engines can read more or less each time.
    """
    exe = _resolve_binary(binary)
    with tempfile.TemporaryDirectory(prefix="parqscope-opt-") as tmpdir:
        out_json = Path(tmpdir) / "optimize.json"
        cli_cmd = [
            exe,
            "optimize",
            str(path),
            "--query",
            query,
            "--engine",
            engine,
            "--queries-per-day",
            str(int(queries_per_day)),
            "--net-profile",
            net_profile,
            "--json",
            str(out_json),
        ]
        if cmd:
            cli_cmd.extend(["--cmd", cmd])
        if sort_by:
            formatted = _format_csv_arg(sort_by)
            if formatted:
                cli_cmd.extend(["--sort-by", formatted])
        if codecs:
            formatted = _format_csv_arg(codecs)
            if formatted:
                cli_cmd.extend(["--codecs", formatted])
        if row_group_rows is not None:
            if isinstance(row_group_rows, int):
                cli_cmd.extend(["--row-group-rows", str(row_group_rows)])
            else:
                formatted = _format_csv_arg(row_group_rows)
                if formatted:
                    cli_cmd.extend(["--row-group-rows", formatted])
        if bloom:
            cli_cmd.append("--bloom")
        if repeat is not None:
            cli_cmd.extend(["--repeat", str(int(repeat))])
        if out is not None:
            cli_cmd.extend(["--out", str(out)])

        proc = subprocess.run(cli_cmd, capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise ParqscopeError(
                proc.stderr.strip() or f"parqscope optimize exited {proc.returncode}"
            )
        return json.loads(out_json.read_text(encoding="utf-8"))


def optimize_workload(
    path: Union[str, Path],
    workload: Union[str, Path],
    *,
    engine: str = "auto",
    sort_by: Optional[Union[str, Sequence[str]]] = None,
    codecs: Optional[Union[str, Sequence[str]]] = None,
    row_group_rows: Optional[int] = None,
    bloom: bool = False,
    queries_per_day: int = 10000,
    repeat: Optional[int] = None,
    out: Optional[Union[str, Path]] = None,
    binary: Optional[Union[str, Path]] = None,
) -> Dict[str, Any]:
    """Finds one layout for every query in `workload`, a file of `;`-separated SQL.

    Comments may set `-- name: daily` and `-- weight: 10` for the query that follows.
    `recommended_index` in the returned report is `None` when no layout beats the input.
    `path` may be a folder of files with the same columns, which are combined into one.
    `repeat` is how often the original and every layout that could win are measured (default 3).
    """
    exe = _resolve_binary(binary)
    with tempfile.TemporaryDirectory(prefix="parqscope-workload-") as tmpdir:
        out_json = Path(tmpdir) / "workload.json"
        cli_cmd = [exe, "optimize", str(path), "--workload", str(workload), "--engine", engine]
        cli_cmd.extend(["--queries-per-day", str(int(queries_per_day)), "--json", str(out_json)])
        for flag, value in (("--sort-by", sort_by), ("--codecs", codecs)):
            formatted = _format_csv_arg(value) if value else ""
            if formatted:
                cli_cmd.extend([flag, formatted])
        if row_group_rows is not None:
            cli_cmd.extend(["--row-group-rows", str(int(row_group_rows))])
        if bloom:
            cli_cmd.append("--bloom")
        if repeat is not None:
            cli_cmd.extend(["--repeat", str(int(repeat))])
        if out is not None:
            cli_cmd.extend(["--out", str(out)])
        proc = subprocess.run(cli_cmd, capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise ParqscopeError(
                proc.stderr.strip() or f"parqscope optimize exited {proc.returncode}"
            )
        return json.loads(out_json.read_text(encoding="utf-8"))


def demo(
    *,
    rows: int = 65536,
    row_group_rows: int = 4096,
    engine: str = "auto",
    binary: Optional[Union[str, Path]] = None,
) -> Dict[str, Any]:
    """Runs the built-in sorted-vs-shuffled Parquet HTTP Range demo and returns parsed JSON."""
    exe = _resolve_binary(binary)
    with tempfile.TemporaryDirectory(prefix="parqscope-demo-") as tmpdir:
        out_json = Path(tmpdir) / "demo.json"
        cli_cmd = [
            exe,
            "demo",
            "--rows",
            str(int(rows)),
            "--row-group-rows",
            str(int(row_group_rows)),
            "--json",
            str(out_json),
        ]
        if engine and engine.strip().lower() != "auto":
            cli_cmd.extend(["--engines", engine.strip()])

        proc = subprocess.run(cli_cmd, capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise ParqscopeError(proc.stderr.strip() or f"parqscope demo exited {proc.returncode}")
        data = json.loads(out_json.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return {"runs": data}
        return data


def assert_gate_passes(verdict: Dict[str, Any]) -> None:
    """Asserts that a CI gate verdict passed, raising a clear AssertionError for pytest."""
    if verdict.get("passed", False):
        return

    bullets: List[str] = []

    # 1. Structured GateVerdict `checks` list (from Rust/MCP JSON or custom fixtures)
    checks = verdict.get("checks")
    if isinstance(checks, list):
        for chk in checks:
            if isinstance(chk, dict) and not chk.get("passed", False):
                rule = chk.get("rule", "gate.check")
                msg = chk.get("message", "threshold violated")
                bullets.append(f"  - {rule}: {msg}")

    # 2. SARIF 2.1.0 gate violations emitted by `parqscope compare`
    if not bullets:
        sarif = verdict.get("sarif")
        if isinstance(sarif, dict):
            runs = sarif.get("runs") or []
            results = runs[0].get("results", []) if runs and isinstance(runs[0], dict) else []
            gate_errors = [
                r
                for r in results
                if isinstance(r, dict)
                and r.get("level") == "error"
                and str(r.get("ruleId", "")).startswith(("slo.", "baseline."))
            ]
            selected = gate_errors or [
                r for r in results if isinstance(r, dict) and r.get("level") == "error"
            ]
            for res in selected:
                rule_id = res.get("ruleId", "gate.violation")
                text = (res.get("message") or {}).get("text", "failed")
                bullets.append(f"  - {rule_id}: {text}")

    # 3. Terminal summary `[FAIL]` lines from `parqscope compare` stdout
    if not bullets:
        summary = str(verdict.get("summary", "") or "")
        for line in summary.splitlines():
            stripped = line.strip()
            if "[FAIL]" in stripped:
                bullets.append(f"  - {stripped}")
        if not bullets and summary.strip():
            bullets.append(f"  - {summary.strip().splitlines()[-1]}")

    if not bullets:
        exit_code = verdict.get("exit_code", "unknown")
        bullets.append(f"  - gate returned passed=False (exit_code={exit_code})")

    raise AssertionError("parqscope CI gate failed:\n" + "\n".join(bullets))
