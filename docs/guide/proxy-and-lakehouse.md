# Live S3 / R2 / GCS Reverse Proxy & Lakehouse Profiling

`parqscope proxy` lets you X-Ray **live production or staging cloud buckets** (AWS S3, Cloudflare R2, Google Cloud Storage, MinIO, or any HTTPS origin) with **zero query rewrites** and **zero extra upstream egress**.

---

## 1. Starting the Live Reverse Proxy (`parqscope proxy`)

```bash
# AWS S3 (us-east-1)
parqscope proxy https://s3.us-east-1.amazonaws.com --port 9000 \
  --label "prod-s3-events" \
  --json s3-trace.json \
  --card s3-xray.svg \
  --html s3-xray.html \
  --ui
```

Point any S3-compatible client or query engine at the loopback proxy using `AWS_ENDPOINT_URL`:

```bash
# DuckDB reading live S3 Parquet or Iceberg/Delta tables
AWS_ENDPOINT_URL=http://127.0.0.1:9000 duckdb -c \
  "SELECT COUNT(*), SUM(amount) FROM read_parquet('s3://my-bucket/events/*.parquet') WHERE event_date = 20250115"

# Polars / PyArrow / DataFusion (via object_store)
AWS_ENDPOINT_URL=http://127.0.0.1:9000 python3 my_query.py

# Spark / Hadoop S3A
# spark.hadoop.fs.s3a.endpoint=http://127.0.0.1:9000
# spark.hadoop.fs.s3a.path.style.access=true
```

### Cloudflare R2 & Google Cloud Storage (GCS)

```bash
# Cloudflare R2
parqscope proxy https://<account-id>.r2.cloudflarestorage.com --port 9000 --ui

# Google Cloud Storage (XML/S3-interop or JSON HTTPS endpoint)
parqscope proxy https://storage.googleapis.com --port 9000 --ui
```

### Transparent SigV4 & Credential Hygiene

`parqscope proxy` forwards `Range`, `Authorization`, `If-None-Match`, `If-Match`, `If-Modified-Since`, `If-Unmodified-Since`, `User-Agent`, `Accept`, all `x-amz-*` (AWS SigV4, session tokens, requester-pays), and all `x-goog-*` headers verbatim to upstream. Credential headers are **never** written to stdout logs or `TraceReport` JSON files.

---

## 2. How Zero-Extra-Egress Passive X-Ray Works

When you press `Ctrl+C`, `parqscope proxy` produces a full canonical `TraceReport` — including 2D Row-Group × Column heatmaps, exact byte-category conservation, causal S3 RTT waves, and all 22 diagnostics — without ever issuing extra upstream `GET` calls:

1. **Constant `O(1)` streaming:** Upstream response bodies stream directly through Hyper in chunks via `InFlightTracker`, preserving true upstream TTFB and exact `delivered_bytes` on mid-stream client aborts.
2. **Bounded passive tail capture:** For binary identity-encoded HTTP `206` (with `Content-Range: bytes start-end/total`) or `200` responses, `StreamTailCapture` passively retains only bytes falling inside the trailing 4 MiB window `[file_size - 4 MiB, file_size)` for up to 64 distinct objects (resetting cleanly if `file_size` or `ETag` changes).
3. **Engine-agnostic `SparseChunkReader` decoding:** On shutdown, `decode_parquet_from_segments()` coalesces captured byte segments and decodes Thrift `FileMetaData` plus optional `OffsetIndex` and `ColumnIndex`:
   - **1-read speculative tail engines** (Polars, DataFusion): a single suffix `Range: bytes=-65536` or `bytes=-262144` supplies the trailer, footer, and often the Page Indexes in one segment.
   - **2-part footer engines** (DuckDB, PyArrow): the 8-byte trailer read (`bytes=(N-8)-(N-1)`) and the subsequent footer read (`bytes=footer_off-(N-9)`) are merged into a contiguous segment automatically.
4. **Full report surfaces:** Use `--json`, `--card`, `--html`, `--markdown`, `--tui`, or `--ui` identically to `parqscope run`.

---

## 3. Multi-File & Hive-Partitioned Dataset Profiling

Both `parqscope run <dir>` (serving files plus S3 `ListObjectsV2` XML at `/?list-type=2`) and `parqscope proxy` automatically detect multi-file datasets:

- **File-level pruning (`file_pruning_pct`):** Measures what share of known Parquet data files were completely skipped by partition pruning or manifest min/max filtering.
- **Interactive multi-file switching:** Press `[` / `]` in `--tui`, use the file selector dropdown in `--ui` Web Studio, or inspect per-file breakdowns in `--json` (`analysis.files[]`).

---

## 4. Apache Iceberg & Delta Lake HTTP I/O Attribution

Lakehouse queries often spend more HTTP round-trip waves traversing table metadata and Merge-on-Read delete files than reading base Parquet data. `parqscope` automatically classifies every intercepted HTTP request path into 11 deterministic categories:

| Table Format | Request Category | Matched Path / Query Pattern |
| :--- | :--- | :--- |
| **Apache Iceberg** | `iceberg_metadata_json` | `*.metadata.json`, `version-hint.text`, `metadata/*.json` |
| **Apache Iceberg** | `iceberg_manifest_list` | `snap-*.avro`, `*manifest-list*.avro` |
| **Apache Iceberg** | `iceberg_manifest` | `*.avro` (non-manifest-list Avro manifests) |
| **Apache Iceberg** | `iceberg_delete_file` | `*-deletes*.parquet`, `*pos-delete*`, `*eq-delete*`, `*_delete*`, `/deletes/`, `/delete/` |
| **Apache Iceberg** | `iceberg_puffin` | `*.puffin` statistics sidecars |
| **Apache Iceberg** | `iceberg_deletion_vector` | `*deletion-vector*`, `*-dv-*.puffin`, `*.dv` |
| **Delta Lake** | `delta_log_json` | `_delta_log/*.json`, `_delta_log/_last_checkpoint`, `_delta_log/*.crc` |
| **Delta Lake** | `delta_checkpoint` | `_delta_log/*.checkpoint*.parquet` |
| **Parquet / S3** | `parquet_data` | `*.parquet`, `*.parq` (excluding checkpoints and delete files) |
| **Parquet / S3** | `list_objects` | `list-type=2` or `list-type=1` query parameter |
| **Other** | `other` | Any auxiliary HTTP request |

`analysis.lakehouse` reports:
- `format`: `iceberg`, `delta`, `hive_partitioned`, or `parquet_dataset`
- `data_files_total`, `data_files_touched`, `file_pruning_pct`
- `metadata_request_count`, `metadata_bytes_downloaded`, `metadata_waves`, `metadata_request_pct`, `metadata_bytes_pct`
- `delete_file_request_count`, `delete_file_bytes_downloaded`
- `categories[]`: per-category `request_count`, `bytes_downloaded`, and isolated `causal_waves`

---

## 5. Lakehouse Diagnostic Rules (#13 & #14)

### Rule #13: `EXCESSIVE_METADATA_IO`

- **Trigger:** `metadata_request_count >= 3` and `metadata_request_pct >= 25.0%` (`Info` for `25%..50%`, `Warning` for `>= 50%`).
- **What it catches:** Long serial chains of Iceberg `metadata.json` → manifest list → uncompacted manifest Avro files, or hundreds of uncheckpointed Delta `_delta_log/*.json` commits dominating query RTT.
- **Remediation:**
  - **Iceberg:** Compact small manifests via `CALL system.rewrite_manifests('db.table')`.
  - **Delta Lake:** Trigger checkpoint creation (`CHECKPOINT` or verify `delta.checkpointInterval`).
  - **Hive / raw S3:** Narrow prefix filters to avoid broad `ListObjectsV2` scans.

### Rule #14: `ICEBERG_DELETE_AMPLIFICATION`

- **Trigger:** `delete_file_request_count > 0` and `delete_file_bytes_downloaded >= 20%` of total query bytes (`Warning`).
- **What it catches:** Iceberg Merge-on-Read positional/equality delete files and v3 deletion vectors piling up after streaming `UPDATE`/`DELETE`/`MERGE` workloads, forcing readers to download large delete artifacts alongside every base data file.
- **Remediation:** Schedule Iceberg data compaction (`CALL system.rewrite_data_files('db.table')`) to materialize deletes into clean base Parquet files.
