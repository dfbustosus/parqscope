# CI Egress Regression Gates

Silent Parquet regressions — a dbt or Spark job dropping `ORDER BY`, shrinking row groups, disabling Page Indexes, or switching compression codecs — can multiply S3 egress and RTT by `10×–33×` without changing a single query result.

`parqscope` turns Parquet HTTP I/O efficiency into a deterministic CI gate with sticky PR heatmaps, JUnit XML test suites, SARIF 2.1.0 Code Scanning alerts, and pre-commit hooks.

---

## Deterministic Exit Codes

| Exit Code | Meaning |
| :---: | :--- |
| `0` | Trace completed and every configured SLO, baseline regression, overlap, and result-parity check passed. |
| `1` | Runtime, configuration, invalid SQL, or missing engine error. |
| `2` | **Gate failure:** at least one `--slo`, `--baseline`, `--fail-on-overlap`, or `--verify-results` parity check failed. |

---

## 1. Scaffold a GitHub Actions Workflow in One Command

```bash
parqscope init-ci \
  --file data/sales.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115"
```

This writes `.github/workflows/parqscope-gate.yml` wired to the reusable `dfbustosus/parqscope` Action and GitHub Code Scanning SARIF upload.

---

## 2. Reusable GitHub Action (`action.yml`)

```yaml
name: Parquet Egress Gate

on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read
  pull-requests: write
  security-events: write

jobs:
  parqscope-gate:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - id: gate
        uses: dfbustosus/parqscope@v0.2.0
        with:
          file: data/sales.parquet
          query: "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115"
          engine: auto
          repeat: "3"
          slo: "max_bytes_mib=1.0,max_http_requests=15,max_overlap_pct=0,min_pruning_pct=85,max_full_scans=0,max_serial_waves=6,max_coalescing_gap_pct=10"
          baseline: baseline/parqscope-trace.json
          max-bytes-regression: "15"
          max-requests-regression: "25"
          fail-on-overlap: "true"
          post-comment: "true"

      - name: Upload SARIF diagnostics to GitHub Code Scanning
        if: always() && hashFiles('parqscope-results.sarif') != ''
        uses: github/codeql-action/upload-sarif@v3
        with:
          sarif_file: parqscope-results.sarif
```

### Action Outputs

Downstream steps can read structured metrics from `${{ steps.gate.outputs.<name> }}`:

- `bytes-downloaded` — Total HTTP bytes delivered.
- `http-requests` — Total HTTP requests issued (`HEAD` + `GET`).
- `serial-waves` — Exact causal sequential HTTP round-trip waves.
- `pruning-pct` — Row-group pruning percentage (`0.0..100.0`).
- `overlap-pct` — Duplicate / overlapping byte percentage.
- `trace-path` — Generated `parqscope-trace.json` path.
- `card-path` — Generated `parqscope-card.svg` path.

---

## 3. Declarative `--slo` Policy Reference

Pass comma-separated `key=value` thresholds to `parqscope run --slo` or `parqscope compare --slo` (or store them under `[profiles.ci]` in `parqscope.toml`):

| SLO Key | Aliases | Type | Passing Condition |
| :--- | :--- | :--- | :--- |
| `max_bytes_mib` | — | float | `total_bytes_downloaded / 2^20 <= limit` |
| `max_http_requests` | `max_requests` | integer | `http_request_count <= limit` |
| `max_overlap_pct` | — | float (`0..100`) | `overlap_pct <= limit` |
| `min_pruning_pct` | `min_row_group_pruning_pct` | float (`0..100`) | `row_group_pruning_pct >= limit` |
| `max_full_scans` | `max_full_file_scans` | integer | `full_get_count <= limit` (set `0` to ban `GET 200` scans) |
| `max_serial_waves` | — | integer | `serial_waves <= limit` (caps critical-path S3 RTT waves) |
| `max_coalescing_gap_pct` | — | float (`0..=100`) | `(coalescing_gap_bytes / total_bytes_downloaded) * 100 <= limit` |
| `max_bytes_regression_pct` | — | float | `bytes_change_pct <= +limit` vs `--baseline` |
| `max_requests_regression_pct` | — | float | `requests_change_pct <= +limit` vs `--baseline` |

When `--baseline` is supplied and both baseline and candidate traces include `result_sha256`, `evaluate_gate` automatically adds a `baseline.result_parity` check and fails with exit code `2` if query results diverge.

---

## 4. Direct CLI Gate (GitLab CI, Buildkite, Jenkins, Local Scripts)

```bash
# Step 1: Capture and commit a verified baseline trace on main
parqscope run data/sales.parquet \
  --query queries/daily_summary.sql \
  --engine duckdb \
  --repeat 3 \
  --verify-results \
  --json baseline/sales-trace.json

# Step 2: Gate every PR against baseline + SLOs and export CI artifacts
parqscope run data/sales.parquet \
  --query queries/daily_summary.sql \
  --engine duckdb \
  --repeat 3 \
  --verify-results \
  --baseline baseline/sales-trace.json \
  --slo "max_bytes_mib=1.0,max_serial_waves=6,max_coalescing_gap_pct=10,max_full_scans=0" \
  --max-bytes-regression 15 \
  --max-requests-regression 25 \
  --fail-on-overlap \
  --junit parqscope-junit.xml \
  --sarif parqscope-results.sarif \
  --pr-comment parqscope-comment.md \
  --card parqscope-card.svg
```

### CI Artifact Formats

- **JUnit XML (`--junit`):** Emits one `<testcase classname="parqscope.gate" name="<rule>"/>` per evaluated check with `<failure>` messages on violations, natively rendered by GitHub Actions, GitLab CI, Buildkite, and Jenkins.
- **SARIF 2.1.0 (`--sarif`):** Emits deduplicated diagnostic rules (`error` / `warning` / `note`) plus failed gate rules (`slo.*`, `baseline.*`) compatible with GitHub Code Scanning.
- **Sticky PR Comment (`--pr-comment`):** Prefixed with `<!-- parqscope-ci-gate -->` so `gh pr comment --edit-last` updates a single comment cleanly across pushes, displaying metric deltas, causal S3 RTT waves, Unicode column block maps, top diagnostics, and pass/fail checks.

### Comparing Two Pre-Recorded Traces (`parqscope compare`)

```bash
parqscope compare baseline/sales-trace.json candidate/sales-trace.json \
  --slo "max_overlap_pct=0,max_serial_waves=6" \
  --max-bytes-regression 10 \
  --junit diff.xml \
  --sarif diff.sarif \
  --card diff.svg
```

---

## 5. Pre-Commit Hook (`.pre-commit-hooks.yaml`)

Block layout regressions locally before code even reaches CI. Add `parqscope-gate` to `.pre-commit-config.yaml`:

```yaml
repos:
  - repo: https://github.com/dfbustosus/parqscope
    rev: v0.2.0
    hooks:
      - id: parqscope-gate
        args:
          - data/sales.parquet
          - --query
          - "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115"
          - --slo
          - "max_bytes_mib=1.0,max_overlap_pct=0,min_pruning_pct=85,max_full_scans=0,max_serial_waves=6"
          - --fail-on-overlap
```

Or combine with `parqscope.toml`:

```yaml
      - id: parqscope-gate
        args: [data/sales.parquet, --query, queries/daily_summary.sql, --profile, ci]
```

---

## 6. Native `pytest` and `cargo test` Gates

- **Python (`pytest`):** Use [`examples/pytest_gate.py`](../../examples/pytest_gate.py) with `parqscope.trace`, `parqscope.compare`, and `parqscope.assert_gate_passes`.
- **Rust (`cargo test`):** Use [`examples/cargo_test_gate.rs`](../../examples/cargo_test_gate.rs) with `parqscope::prelude::*` (`trace_query`, `SloPolicy::parse`, `evaluate_gate`, `assert_gate_passes`).
