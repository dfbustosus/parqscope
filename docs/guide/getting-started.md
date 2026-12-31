# Getting Started with `parqscope`

`parqscope` lets you observe every HTTP `HEAD` and RFC 9110 `Range` byte that **DuckDB, Polars, Apache DataFusion, PyArrow, ClickHouse, Spark, Trino, or any custom reader** downloads from Parquet files — locally or against live S3/R2/GCS buckets — and enforce egress SLOs in CI.

---

## 1. Install `parqscope`

Every prebuilt release channel ships static binaries verified against the release `SHA256SUMS` manifest.

| Channel | Command |
| :--- | :--- |
| **Homebrew** (macOS / Linux) | `brew install dfbustosus/tap/parqscope` |
| **uvx** (zero-install CLI) | `uvx parqscope demo --ui` |
| **PyPI** (Python SDK + CLI) | `pip install parqscope` |
| **cargo-binstall** (prebuilt Rust) | `cargo binstall parqscope` |
| **Cargo** (build from source, Rust 1.88+) | `cargo install parqscope` |
| **mise** (polyglot tool manager) | `mise use -g ubi:dfbustosus/parqscope` |
| **Scoop** (Windows) | `scoop install https://raw.githubusercontent.com/dfbustosus/parqscope/main/packaging/scoop/parqscope.json` |
| **Nix Flake** | `nix run github:dfbustosus/parqscope -- demo` |
| **Docker (GHCR)** | `docker run --rm ghcr.io/dfbustosus/parqscope:latest demo` |
| **POSIX Shell** (macOS / Linux) | `curl -fsSL https://raw.githubusercontent.com/dfbustosus/parqscope/main/install.sh \| sh` |
| **Windows PowerShell** | `irm https://raw.githubusercontent.com/dfbustosus/parqscope/main/install.ps1 \| iex` |

### Shell Completions & Man Page

```bash
# zsh / bash / fish / powershell
parqscope completions zsh > "${fpath[1]}/_parqscope"
parqscope manpage > parqscope.1
```

---

## Try It on Any Parquet File

```bash
parqscope data.parquet                                   # audit a local file
parqscope https://example.com/data.parquet               # audit a remote file
parqscope run data.parquet --query "SELECT ..."          # trace what a query downloads
```

`parqscope <file-or-url>` is shorthand for `parqscope inspect <file-or-url>`. It prints the layout, lists layout problems, and ends with a query you can run next.

### Remote files

`inspect` and `run` accept the URL of a single Parquet file:

| Form | Reads |
| :--- | :--- |
| `https://host/path/file.parquet` | Any server that supports HTTP Range requests, including presigned URLs |
| `s3://bucket/key` | Public S3 objects (for private ones, pass a presigned `https://` URL) |
| `gs://bucket/key` | Public Google Cloud Storage objects |
| `hf://datasets/<owner>/<name>/<path>` | Public Hugging Face datasets; add `@<revision>` or `@~parquet` after the name for another branch |

- `inspect` downloads only the footer and Page Index. The digest it prints is a footer fingerprint, not the file's SHA-256.
- `run` sends the engine through a loopback proxy limited to that one object. Reading the layout first costs a few extra requests, which are not counted in the trace.
- The query string of a URL is never written to reports, trace JSON, or share links, and never passed to the engine.
- Wall time reflects your real network, so `--net-profile`, `--latency-ms`, and `--bandwidth-mbps` do not apply.
- Directories, globs, and `optimize` need local files.

---

## 2. Check Installed Engines (`parqscope doctor`)

`parqscope` automatically discovers query engines available on your machine (and always includes its zero-dependency built-in HTTP Range `probe` engine):

```bash
parqscope doctor
# Machine-readable JSON for CI scripts:
parqscope doctor --json
```

Supported engines: `duckdb`, `polars`, `datafusion`, `pyarrow`, `clickhouse`, `clickhouse-read`, `clickhouse-threadpool`, `spark`, `trino`, `probe` (built-in), and `custom` (`--cmd`). Missing engines print the exact install command. If none are installed, `parqscope demo --ui` still runs with the built-in probe.

Spark reads loopback Parquet through Hadoop S3A (`s3a://parqscope/...`). Directory datasets are read from the S3A bucket root so Hive partition discovery and pruning work. The loopback server emits `Last-Modified` on object HEAD/GET and `ListObjects` responses because Hadoop S3A 3.5 rejects listings without it. `parqscope` selects `hadoop-aws` jars that match the local Spark Hadoop client. Spark 4 requires Java 17+. The first `--engine spark` run may download `hadoop-aws` jars. To trace Spark through the live proxy, point `spark.hadoop.fs.s3a.endpoint` at `parqscope proxy`. Trino talks to `PARQSCOPE_TRINO_SERVER` (default `http://127.0.0.1:8080`) and optional `PARQSCOPE_TRINO_CATALOG` / `PARQSCOPE_TRINO_SCHEMA` / `PARQSCOPE_TRINO_TABLE`.

### ClickHouse HTTP read-method presets

ClickHouse can fetch remote Parquet with `SETTINGS remote_filesystem_read_method='read'` or `'threadpool'`. Trace both presets on the same file:

```bash
parqscope run sales.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115" \
  --engine clickhouse-read,clickhouse-threadpool \
  --verify-results
```

`--engine clickhouse --clickhouse-read-method read` is equivalent to `--engine clickhouse-read`. Reports stamp the engine name as `clickhouse-read` or `clickhouse-threadpool`, and comparison output includes a read-method note with downloaded bytes and request counts. `--engine clickhouse` keeps ClickHouse's own default and does not inject a `SETTINGS` clause.

---

## 3. Run the 2-Second Sorted vs. Shuffled Experiment (`parqscope demo`)

Reproduce the flagship `33.0×` sorted-vs-shuffled Parquet HTTP egress spread with zero local data files:

```bash
# Fast default demo (262,144 rows, 32 row groups)
parqscope demo

# Full 1M-row benchmark with shareable SVG card + interactive Local Web Studio
parqscope demo --rows 1048576 --row-group-rows 32768 --card comparison.svg --ui
```

Pass `--engines duckdb,polars,datafusion,pyarrow,spark,trino` to compare specific engines side by side, or `--tui` for the keyboard-driven Ratatui terminal inspector. In the TUI, press `s` / `S` to export a dark or light SVG card, or `H` to write a standalone HTML report. Running `parqscope` with no arguments prints a start-here screen.

---

## 4. Trace Your Own Parquet Files (`parqscope run`)

Point `parqscope run` at any local `.parquet` file or Hive-partitioned directory. Queries reference table `data` (or `{{url}}` for custom table expressions):

```bash
parqscope run sales.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115" \
  --engine duckdb,polars,datafusion \
  --repeat 3 \
  --verify-results \
  --fail-on-overlap \
  --net-profile s3-same-region \
  --json trace.json \
  --card diff.svg \
  --ui
```

Key flags:

- `--query`: inline SQL string or path to a `.sql` file.
- `--engine`: repeatable (`--engine duckdb --engine polars`) or comma-separated. ClickHouse presets: `clickhouse-read` and `clickhouse-threadpool`.
- `--clickhouse-read-method`: `read` or `threadpool`; requires `--engine clickhouse`.
- `--repeat N`: runs `N` cold iterations per engine (disabling object & HTTP metadata caches) and selects the median-bytes trace while printing dispersion stats.
- `--verify-results`: computes canonical `result_sha256` across engines and exits with code `2` if outputs disagree.
- `--net-profile`: `local` (0 ms), `s3-same-region` (18 ms, 1000 Mbps), `s3-cross-region` (75 ms, 400 Mbps), or `wan` (120 ms, 100 Mbps). Override individually via `--latency-ms` and `--bandwidth-mbps`.
- `--cmd`: trace **any** external reader (Spark, Trino, Arrow C++, Go, etc.) using `$PARQSCOPE_URL` or `{{url}}`.
- `--share`: prints a zero-backend `#share=v1.` permalink that opens directly in the [Live Playground](https://dfbustosus.github.io/parqscope/studio/).

---

## 5. Static Inspection, Saved Trace Viewing & Synthetic Datasets

```bash
# Inspect static Parquet byte layout, compression ratios, Page Indexes, and ColumnIndex sort order
parqscope inspect sales.parquet

# Open saved TraceReport JSON files in TUI, Web Studio, or export headless SVG/HTML
parqscope view trace-a.json trace-b.json --ui
parqscope view trace-a.json trace-b.json --card diff.svg --html report.html

# Generate deterministic benchmark layouts (sorted, shuffled, clustered, no-page-index, with-bloom, wide, nested, hive)
parqscope synth bench.parquet --layout wide --rows 262144 --row-group-rows 16384 --compression snappy
```

---

## 6. Project Config & Profiles (`parqscope.toml`)

Drop a `parqscope.toml` at your repository root (start from [`examples/parqscope.example.toml`](../../examples/parqscope.example.toml)) to standardize defaults and reusable CI / cloud / optimizer profiles across your team:

```toml
[defaults]
engine = "auto"
net_profile = "local"
verify_results = true

[profiles.ci]
net_profile = "s3-same-region"
slo = "max_bytes_mib=1.0,max_overlap_pct=0,min_pruning_pct=85,max_full_scans=0,max_serial_waves=6"
repeat = 3
fail_on_overlap = true
max_bytes_regression = 15.0

[profiles.optimize]
net_profile = "s3-same-region"
queries_per_day = 10_000
codecs = ["snappy", "lz4", "gzip"]
row_group_rows = 32_768
bloom = true
```

Select a named profile on the CLI with `--profile ci` (explicit CLI flags always take precedence over `parqscope.toml`).

---

## Next Steps

- [CI Egress Regression Gates](./ci-gates.md)
- [Live S3/R2/GCS Proxy & Lakehouse Profiling](./proxy-and-lakehouse.md)
- [Counterfactual Layout Optimizer & Cloud Cost Calculator](./optimize-and-cost.md)
- [MCP Server, Python SDK & Rust Library](./mcp-and-sdks.md)
- [Methodology, Invariants & Schema](./methodology.md)
