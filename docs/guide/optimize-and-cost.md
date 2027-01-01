# Counterfactual Physical Layout Optimizer & Cloud Cost Calculator

`parqscope optimize` (alias `parqscope advise`) eliminates guesswork when tuning Parquet physical layouts. Instead of applying generic rules of thumb, it materializes candidate layouts in pure safe Rust, **re-traces the exact same SQL query and engine over HTTP Range requests**, verifies output SHA-256 parity, and projects monthly and annual cloud egress + API savings across AWS S3, Cloudflare R2, and GCS.

---

## 1. Quick Example

```bash
parqscope optimize shuffled.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115" \
  --engine duckdb \
  --codecs snappy,lz4,gzip \
  --bloom \
  --queries-per-day 10000 \
  --net-profile s3-same-region \
  --out optimized.parquet \
  --json optimize-report.json \
  --card before-after.svg \
  --html before-after.html \
  --ui
```

On a 1M-row shuffled dataset, `parqscope optimize` automatically infers `sort_by = ["event_date"]` from `WHERE event_date = 20250115`, benchmarks every candidate layout, confirms exact `result_sha256` parity (`OK`), writes the winning file to `optimized.parquet`, and outputs before-vs-after SVG cards and USD savings tables.

---

## 2. Automatic SQL Sort-Key Inference

When `--sort-by` is omitted, `infer_sort_columns_from_sql()` inspects the `WHERE` clause (stopping at `GROUP BY`, `ORDER BY`, `HAVING`, `LIMIT`, or `;`, and skipping single-quoted string literals):

1. Matches tokens case-insensitively against the Parquet leaf schema.
2. Places **equality predicates** (`=`, `IN`) first, because leading equality keys localize matching rows into minimal contiguous row groups.
3. Places **range predicates** (`BETWEEN`, `<`, `<=`, `>`, `>=`) second for compound sort keys.

Example:

```sql
WHERE amount > 100 AND event_date = 20250115 AND region = 'us-east'
-- Inferred sort order: ["event_date", "region", "amount"]
```

To test a custom ordering (for example, multi-tenant `(tenant_id, event_date)`), pass `--sort-by tenant_id,event_date`.

---

## 3. Counterfactual Candidate Grid

`parqscope optimize` builds a matrix of Parquet physical layouts, writing every candidate with full page-level statistics (`ColumnIndex` + `OffsetIndex` enabled) and pure-Rust Arrow ascending nulls-last sorting:

| Axis | CLI Flag | Supported Values / Behavior |
| :--- | :--- | :--- |
| **Sort Key** | `--sort-by` | Explicit comma-separated columns, or auto-inferred from SQL `WHERE`. |
| **Compression Codecs** | `--codecs` | `snappy`, `lz4`, `gzip`, `brotli`, `zstd`, `uncompressed` (default: `snappy,gzip`). |
| **Row-Group Sizing** | `--row-group-rows` | Explicit target rows per row group, or auto-tuned (~32 pruneable row groups clamped to `[1000, 131072]`). When auto-tuning datasets with `>= 16,384` rows and sort keys, also explores a finer-grained candidate (`target_rg / 2`, clamped to `>= 4096` / `>= 512`) to test pruning precision vs. Thrift footer overhead. |
| **Bloom Filters** | `--bloom` | Adds a candidate with split-block Bloom filters enabled on all sort-key columns (high value for high-cardinality point lookups like `order_id` or `user_uuid`). |
| **Custom Readers** | `--cmd` | Benchmarks any external reader via `{{url}}` / `$PARQSCOPE_URL`. |

### Deterministic Ranking & SHA-256 Parity Guarantee

Every candidate is re-traced with `verify_results = true`. Candidates are ranked strictly by:

1. **Result parity first:** Any candidate whose `result_sha256` disagrees with the baseline (`Some(false)`) is demoted behind parity-verified candidates, and is never recommended or written to `--out`.
2. **Lowest `bytes_max`**, the bytes downloaded in the worst run (primary cloud egress objective).
3. **Fewest `serial_waves`** (critical-path S3 RTT latency).
4. **Fewest `http_requests`** (GET API cost).
5. **Smallest on-disk `file_size_bytes`** (storage cost tiebreaker).

### Repeated Measurements (`--repeat`)

Engines can adapt to timing. DuckDB, for example, can read much more or less from run to run when matching rows are scattered over a file, so one lucky run could make a poor layout look best. `optimize` therefore measures more than once, with `--query` and `--workload`:

- The original file and every layout that could still win are measured 3 times. Change this with `--repeat 5`; `--repeat 1` is fastest. `repeat` in `parqscope.toml` applies only to `parqscope run`.
- Layouts are ranked by their **worst** run. The table shows the median run, and adds `varies 16.9 MiB to 37.2 MiB` when runs differ by more than 5%.
- A layout is dropped as soon as it cannot win. More runs can only raise its worst, so this saves time without changing the recommendation. Numbers of dropped layouts are approximate.
- In JSON, `runs` says how often each layout was measured.

If no layout beats the original in every run, nothing is recommended and `--out` writes no file.

---

## Optimizing for Many Queries (`--workload`)

One file usually serves several queries, and the best sort key for one can hurt the others. Put them in a `;`-separated SQL file. Comments can name a query and set how often it runs relative to the rest (default `1`):

```sql
-- name: daily dashboard
-- weight: 20
SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115;

-- name: order lookup
SELECT order_id, amount FROM data WHERE order_id = 150000;
```

```bash
parqscope optimize sales.parquet --workload queries.sql --engine duckdb --out optimized.parquet
```

1. **Compare row orders.** Every query is traced against up to 8 orders: the original, each query's own sort key, combined keys, and Z-order over the 2 or 3 heaviest filter columns. `--sort-by a,b` limits this to those columns.
2. **Tune the best order** with the remaining codecs, a finer row-group size, and Bloom filters (`--bloom`). Without `--codecs`, it tries the input file's own codec, ZSTD, and Gzip.
3. **Rank by weighted average bytes per query**, using each query's [worst run](#repeated-measurements---repeat). A layout is recommended only if even that beats the input file's median, and it returns the same results.

- `WORSE` counts queries that download over 5% more than on the input file, comparing worst runs. If the recommended layout has any, the report also names the best layout that has none.
- `RESULTS` is `partial` when some queries cannot be compared. `LIMIT` without `ORDER BY` may return any rows, so it is never compared.
- Ranking uses bytes, not requests. A layout that needs more requests can cost more where only requests are billed, and the report says so.
- Z-order accepts up to 4 columns. Nested columns cannot be ordering keys.
- `--workload` cannot be combined with `--query`, `--card`, `--html`, or `--ui`.

Run time grows with layouts × queries, and the input is held in memory.

### Combining a Folder of Files

The input may also be a folder. Every layout then combines its files into one, which helps when many small files cause many requests:

```bash
parqscope optimize sales/ --workload queries.sql --engine duckdb --out sales-combined.parquet
```

- All files need the same columns, in the same order and with the same types.
- `--out` must be outside the folder, so that its rows are not read twice. The original files are not changed.
- Partitioned folders (`date=2025-01-15/`) are refused, because those values exist only in the folder names. Optimize one partition at a time.
- Delta and Iceberg tables are refused. Use the table's own `OPTIMIZE` or rewrite command.

---

## 4. Cloud Egress & API Cost Formulas

`parqscope optimize` projects monthly (`queries_per_day × 30`) and annual (`monthly × 12`) cloud spend plus cost per 1,000,000 queries across five standard object-store pricing tiers:

| Profile ID | Cloud Tier | Egress (`USD / GiB`) | GET API (`USD / 1,000 reqs`) |
| :--- | :--- | :---: | :---: |
| `s3-same-region` | AWS S3 Standard (same-region) | `0.00` | `0.0004` |
| `s3-cross-region` | AWS S3 Cross-Region / Inter-AZ | `0.02` | `0.0004` |
| `s3-internet` | AWS S3 Internet / Cross-Cloud Egress | `0.09` | `0.0004` |
| `r2` | Cloudflare R2 (zero egress) | `0.00` | `0.00036` |
| `gcs` | GCS Standard (inter-region) | `0.02` | `0.0004` |

### Exact Cost Equations

```text
bytes_per_gib      = 1024^3 = 1,073,741,824
egress_usd_per_q   = (bytes_per_query / bytes_per_gib) × usd_per_gib_egress
api_usd_per_q      = (requests_per_query / 1000.0) × usd_per_1k_get
cost_usd(Q)        = (egress_usd_per_q + api_usd_per_q) × Q

monthly_usd        = cost_usd(queries_per_day × 30)
monthly_savings    = baseline_monthly_usd - optimized_monthly_usd
annual_savings     = monthly_savings × 12
```

Even on zero-egress tiers (`s3-same-region` and Cloudflare `r2`), eliminating 60+ wasted `GET 206` requests per query saves measurable API spend at high query volume — and slashes wall-clock tail latency by collapsing causal RTT waves.

---

## 5. Programmatic Optimization (Python SDK, MCP & `parqscope.toml`)

- **Python SDK:**
  ```python
  import parqscope as ps

  opt = ps.optimize(
      "shuffled.parquet",
      "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115",
      engine="duckdb",
      codecs=["snappy", "lz4", "gzip"],
      bloom=True,
      queries_per_day=10_000,
      net_profile="s3-same-region",
      out="optimized.parquet",
  )
  ```
- **MCP Tool:** AI coding agents call `parqscope_optimize` (one query) or `parqscope_optimize_workload` (many) directly over stdio JSON-RPC (see [MCP & SDKs](./mcp-and-sdks.md)).
- **`parqscope.toml` Profile:** Configure `codecs`, `row_group_rows`, `bloom`, and `queries_per_day` once under `[profiles.optimize]` and run `parqscope optimize file.parquet --query query.sql --profile optimize`.
