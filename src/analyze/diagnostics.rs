//! Automated rule-based I/O diagnostic linter with actionable remediation advice.
//!
//! Evaluates 22 rules (18 Parquet file rules + 4 Lakehouse table rules) covering
//! full scans, request amplification, overlap/duplication, row-group pruning,
//! PageIndex presence, speculative tail reads, keep-alive pooling, stream aborts,
//! coalescing gap waste, uncompressed columns, tiny row groups, footer bloat,
//! skewed row-group sizes, unused Bloom filters, cold metadata amplification,
//! wide `SELECT *` scans, dictionary fallback bloat, missing min/max statistics, excessive lakehouse metadata
//! I/O, Iceberg Merge-on-Read delete amplification, Delta UniForm mixed metadata,
//! and Liquid Clustering `WHERE` mismatch.

use serde::{Deserialize, Serialize};

use crate::analyze::lakehouse::LakehouseSummary;
use crate::analyze::metrics::{ColumnAccessSummary, FileTraceAnalysis};
use crate::parquet_map::{ColumnInfo, ParquetFileMap, RegionKind};

/// Severity level for an automated Parquet I/O diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticSeverity {
    /// Informational observation.
    Info,
    /// Actionable performance inefficiency.
    Warning,
    /// Severe I/O pathology (full scan, extreme request amplification, heavy duplication).
    Critical,
}

/// Automated finding explaining an observed Parquet HTTP access inefficiency.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostic {
    /// Stable machine-readable rule identifier (e.g. `FULL_FILE_SCAN`, `REQUEST_AMPLIFICATION`).
    pub code: String,
    /// Severity level.
    pub severity: DiagnosticSeverity,
    /// Concise human-readable title.
    pub title: String,
    /// Specific measured detail from the trace.
    pub detail: String,
    /// Concrete remediation hint for data engineers or engine developers.
    pub remediation: String,
    /// Affected file name, if scoped to a single file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
}

/// Evaluates all 17 Parquet file diagnostic rules across the analyzed files in a trace
/// (paired with [`evaluate_lakehouse_diagnostics`] for all 21 rules: 17 Parquet file
/// rules + 4 Lakehouse table rules).
pub fn evaluate_diagnostics(
    maps: &[ParquetFileMap],
    analyses: &[FileTraceAnalysis],
) -> Vec<Diagnostic> {
    evaluate_diagnostics_with_query(maps, analyses, None)
}

/// Evaluates Parquet file diagnostic rules, using `query` when a rule needs SQL context.
pub fn evaluate_diagnostics_with_query(
    maps: &[ParquetFileMap],
    analyses: &[FileTraceAnalysis],
    query: Option<&str>,
) -> Vec<Diagnostic> {
    let mut out = Vec::new();

    for (map, fa) in maps.iter().zip(analyses.iter()) {
        let fname = Some(fa.file_name.clone());

        // 1. FULL_FILE_SCAN
        if fa.full_get_count > 0 {
            out.push(Diagnostic {
                code: "FULL_FILE_SCAN".into(),
                severity: DiagnosticSeverity::Critical,
                title: "Unranged full-file HTTP GET detected".into(),
                detail: format!(
                    "{} issued {} unranged GET (HTTP 200) request(s), downloading the full {} bytes instead of ranged byte slices.",
                    fa.file_name, fa.full_get_count, fa.file_size
                ),
                remediation: "Verify the engine's HTTP Range reader is enabled and not falling back to full-object downloads.".into(),
                file_name: fname.clone(),
            });
        }

        // 2. REQUEST_AMPLIFICATION
        if fa.http_request_count >= 64 && fa.request_sizes.median_bytes < 64 * 1024 {
            let sev = if fa.http_request_count >= 256 {
                DiagnosticSeverity::Critical
            } else {
                DiagnosticSeverity::Warning
            };
            out.push(Diagnostic {
                code: "REQUEST_AMPLIFICATION".into(),
                severity: sev,
                title: "High HTTP request amplification with tiny reads".into(),
                detail: format!(
                    "{} HTTP requests ({} causal serial waves) with median size {} B — on 20 ms S3 RTT this adds ~{} ms RTT overhead.",
                    fa.http_request_count,
                    fa.serial_waves,
                    fa.request_sizes.median_bytes,
                    (fa.serial_waves as u64).saturating_mul(20)
                ),
                remediation: "Enable engine read coalescing / prefetching or increase Parquet row-group / page sizes to reduce HTTP round trips.".into(),
                file_name: fname.clone(),
            });
        }

        // 3. DUPLICATE_RANGE_FETCH
        if fa.overlap_pct >= 5.0 || fa.duplicate_range_count > 0 {
            let sev = if fa.overlap_pct >= 20.0 {
                DiagnosticSeverity::Critical
            } else {
                DiagnosticSeverity::Warning
            };
            out.push(Diagnostic {
                code: "DUPLICATE_RANGE_FETCH".into(),
                severity: sev,
                title: "Overlapping or repeated byte-range downloads".into(),
                detail: format!(
                    "{} redundant bytes ({:.2}% overlap, {} exact duplicate range(s)) were downloaded more than once.",
                    fa.overlap_bytes, fa.overlap_pct, fa.duplicate_range_count
                ),
                remediation: "Check for duplicate subqueries, disabled footer/page caching, or overlapping async prefetch windows.".into(),
                file_name: fname.clone(),
            });
        }

        // 4. POOR_ROW_GROUP_PRUNING
        if fa.total_row_groups >= 4
            && fa.row_groups_touched * 10 >= fa.total_row_groups * 8
            && fa.total_bytes_downloaded >= 256 * 1024
        {
            let where_cols = query.map(extract_where_columns).unwrap_or_default();
            let is_filter = |c: &ColumnInfo| {
                where_cols
                    .iter()
                    .any(|w| w.eq_ignore_ascii_case(leaf_name(&c.name)))
            };
            let unordered: Vec<&ColumnInfo> = map
                .columns
                .iter()
                .filter(|c| c.boundary_order.as_deref() == Some("UNORDERED"))
                .collect();
            // Name the filter columns when the query is known: they are the ones worth sorting by.
            let unsorted_filters: Vec<&str> = unordered
                .iter()
                .filter(|c| is_filter(c))
                .map(|c| c.name.as_str())
                .collect();
            let (order_note, remediation) = if !unsorted_filters.is_empty() {
                let cols = unsorted_filters.join(", ");
                (
                    format!(" Filter column(s) not sorted in this file: {cols}."),
                    format!("Sort the Parquet file by {cols} and tune row-group size (`parqscope optimize` measures the gain for this query)."),
                )
            } else {
                let cols: Vec<&str> = unordered.iter().take(3).map(|c| c.name.as_str()).collect();
                let note = if cols.is_empty() {
                    String::new()
                } else {
                    format!(
                        " Columns not sorted across row groups: {}.",
                        cols.join(", ")
                    )
                };
                (
                    note,
                    "Sort or Z-order the Parquet file by the primary filter column (e.g. event_date or tenant_id) and tune row-group size.".to_string(),
                )
            };
            out.push(Diagnostic {
                code: "POOR_ROW_GROUP_PRUNING".into(),
                severity: DiagnosticSeverity::Warning,
                title: "Low row-group pruning efficiency".into(),
                detail: format!(
                    "Engine read {}/{} row groups ({:.1}% pruned) — min/max statistics could not eliminate most row groups.{}",
                    fa.row_groups_touched, fa.total_row_groups, fa.row_group_pruning_pct, order_note
                ),
                remediation,
                file_name: fname.clone(),
            });
        }

        // 5. MISSING_PAGE_INDEX
        if !map.has_page_index && fa.total_row_groups >= 2 {
            out.push(Diagnostic {
                code: "MISSING_PAGE_INDEX".into(),
                severity: DiagnosticSeverity::Info,
                title: "Parquet file lacks ColumnIndex / OffsetIndex".into(),
                detail: format!(
                    "{} has no Page Index metadata, preventing sub-row-group page skipping.",
                    fa.file_name
                ),
                remediation: "Write files with page-level statistics enabled (Parquet PageIndex v2) so engines can prune individual data pages.".into(),
                file_name: fname.clone(),
            });
        }

        // 22. MISSING_STATISTICS
        if fa.total_row_groups >= 2 && !map.chunks.is_empty() {
            let has_stats = |col: usize| {
                map.chunks.iter().any(|ch| {
                    ch.column_index == col && (ch.min_value.is_some() || ch.max_value.is_some())
                })
            };
            let where_cols = query.map(extract_where_columns).unwrap_or_default();
            let bare_filters: Vec<&str> = map
                .columns
                .iter()
                .filter(|c| {
                    !has_stats(c.index)
                        && where_cols
                            .iter()
                            .any(|w| w.eq_ignore_ascii_case(leaf_name(&c.name)))
                })
                .map(|c| c.name.as_str())
                .collect();
            let scope = if !map.columns.iter().any(|c| has_stats(c.index)) {
                Some("any column".to_string())
            } else if !bare_filters.is_empty() {
                Some(format!("filter column(s) {}", bare_filters.join(", ")))
            } else {
                None
            };
            if let Some(scope) = scope {
                out.push(Diagnostic {
                    code: "MISSING_STATISTICS".into(),
                    severity: DiagnosticSeverity::Warning,
                    title: "No min/max statistics to prune row groups with".into(),
                    detail: format!(
                        "{} stores no min/max statistics for {scope}, so a WHERE clause cannot use them to skip any of its {} row groups.",
                        fa.file_name, fa.total_row_groups
                    ),
                    remediation: "Rewrite the file with column statistics enabled (the default in current DuckDB, PyArrow, Polars, and Spark writers).".into(),
                    file_name: fname.clone(),
                });
            }
        }

        // 6. TAIL_OVERREAD
        let tail_pct = if fa.total_bytes_downloaded > 0 {
            (fa.tail_overread_bytes as f64 / fa.total_bytes_downloaded as f64) * 100.0
        } else {
            0.0
        };
        if fa.tail_overread_bytes >= 64 * 1024
            || (fa.tail_overread_bytes >= 16 * 1024 && tail_pct >= 15.0)
        {
            out.push(Diagnostic {
                code: "TAIL_OVERREAD".into(),
                severity: DiagnosticSeverity::Info,
                title: "Speculative footer tail read swept column data".into(),
                detail: format!(
                    "Initial footer tail read fetched {} B ({:.1}% of total I/O) of column data ahead of the Parquet footer.",
                    fa.tail_overread_bytes, tail_pct
                ),
                remediation: "Expected for engines using large speculative footer reads (e.g. 64 KiB-1 MiB); ensure the engine caches tail bytes instead of re-reading them.".into(),
                file_name: fname.clone(),
            });
        }

        // 7. NO_KEEPALIVE_REUSE
        // In HTTP/1.1, a client running `max_concurrency` requests in parallel MUST open at least
        // `max_concurrency` sockets; true keep-alive failure occurs only when distinct TCP
        // connections exceed peak concurrency significantly (`unique_connections > 2 * max_concurrency`).
        if fa.http_request_count >= 10
            && fa.unique_connections * 2 >= fa.http_request_count
            && fa.unique_connections > fa.max_concurrency.max(1).saturating_mul(2)
        {
            out.push(Diagnostic {
                code: "NO_KEEPALIVE_REUSE".into(),
                severity: DiagnosticSeverity::Warning,
                title: "Poor HTTP keep-alive connection reuse".into(),
                detail: format!(
                    "{} HTTP requests opened {} distinct TCP connections (peak concurrency {}, avg {:.1} reqs/conn).",
                    fa.http_request_count,
                    fa.unique_connections,
                    fa.max_concurrency,
                    fa.http_request_count as f64 / fa.unique_connections.max(1) as f64
                ),
                remediation: "Enable HTTP/1.1 keep-alive pooling or HTTP/2 multiplexing in the client/engine to avoid repeated TLS handshakes.".into(),
                file_name: fname.clone(),
            });
        }

        // 8. EARLY_STREAM_ABORT
        if fa.aborted_request_count > 0 {
            out.push(Diagnostic {
                code: "EARLY_STREAM_ABORT".into(),
                severity: DiagnosticSeverity::Info,
                title: "Client aborted Range stream(s) before EOF".into(),
                detail: format!(
                    "{} request(s) closed before receiving all requested bytes (typical of LIMIT early-stop or cancelled prefetch).",
                    fa.aborted_request_count
                ),
                remediation: "Inspect whether speculative read-ahead is requesting larger byte ranges than necessary for LIMIT queries.".into(),
                file_name: fname.clone(),
            });
        }

        // 9. WIDE_COALESCING_GAP
        let gap_pct = if fa.total_bytes_downloaded > 0 {
            (fa.coalescing_gap_bytes as f64 / fa.total_bytes_downloaded as f64) * 100.0
        } else {
            0.0
        };
        if fa.coalescing_gap_bytes >= 32 * 1024 && gap_pct >= 10.0 {
            out.push(Diagnostic {
                code: "WIDE_COALESCING_GAP".into(),
                severity: DiagnosticSeverity::Warning,
                title: "Coalesced HTTP Range reads swept wide inter-chunk gaps".into(),
                detail: format!(
                    "{} B ({:.1}% of downloaded I/O) were swept across padding, indexes, or unprojected bystander columns bridged inside wide Range reads.",
                    fa.coalescing_gap_bytes, gap_pct
                ),
                remediation: "Lower the engine's Range coalescing max-gap threshold (e.g. 64-256 KiB) or reorder frequently co-projected columns adjacent in the Parquet schema.".into(),
                file_name: fname.clone(),
            });
        }

        // 10. UNCOMPRESSED_LARGE_COLUMN
        let mut uncompressed_downloaded_cols: Vec<String> = Vec::new();
        for col_acc in &fa.columns {
            if col_acc.bytes_downloaded < 256 * 1024
                || (only_grazed_by_tail(col_acc, fa)
                    && query_reads(query, &col_acc.column_name) != Some(true))
            {
                continue;
            }
            let is_uncompressed = map.chunks.iter().any(|ch| {
                ch.column_index == col_acc.column_index
                    && ch.compression.eq_ignore_ascii_case("UNCOMPRESSED")
            });
            if is_uncompressed {
                uncompressed_downloaded_cols.push(format!(
                    "{} ({} B)",
                    col_acc.column_name, col_acc.bytes_downloaded
                ));
            }
        }
        if !uncompressed_downloaded_cols.is_empty() {
            out.push(Diagnostic {
                code: "UNCOMPRESSED_LARGE_COLUMN".into(),
                severity: DiagnosticSeverity::Warning,
                title: "Large downloaded column(s) stored UNCOMPRESSED".into(),
                detail: format!(
                    "Uncompressed column data downloaded over HTTP: {}.",
                    uncompressed_downloaded_cols.join(", ")
                ),
                remediation: "Rewrite Parquet files with ZSTD (level 1-3) or SNAPPY compression to cut S3 egress bytes by 2x-6x.".into(),
                file_name: fname.clone(),
            });
        }

        // 11. TINY_ROW_GROUPS
        if map.num_row_groups >= 16 && map.file_size >= 512 * 1024 {
            let total_rg_bytes: u64 = map
                .row_groups
                .iter()
                .map(|rg| rg.total_compressed_bytes)
                .sum();
            let avg_rg_bytes = total_rg_bytes / (map.num_row_groups as u64);
            if avg_rg_bytes < 512 * 1024 {
                out.push(Diagnostic {
                    code: "TINY_ROW_GROUPS".into(),
                    severity: DiagnosticSeverity::Warning,
                    title: "Fragmented tiny Parquet row groups".into(),
                    detail: format!(
                        "{} has {} row groups averaging only {} B compressed each (recommended cloud target: 32-256 MiB).",
                        fa.file_name, map.num_row_groups, avg_rg_bytes
                    ),
                    remediation: "Compact or rewrite with larger row groups (e.g. 100K-1M rows / 64-128 MiB) to shrink footer overhead and improve HTTP Range throughput.".into(),
                    file_name: fname.clone(),
                });
            }
        }

        // 12. EXCESSIVE_FOOTER_RATIO
        if map.footer_len >= 64 * 1024 && map.file_size > 0 {
            let footer_pct = (map.footer_len as f64 / map.file_size as f64) * 100.0;
            if footer_pct >= 10.0 {
                out.push(Diagnostic {
                    code: "EXCESSIVE_FOOTER_RATIO".into(),
                    severity: if footer_pct >= 25.0 {
                        DiagnosticSeverity::Warning
                    } else {
                        DiagnosticSeverity::Info
                    },
                    title: "Parquet Thrift footer consumes excessive share of file".into(),
                    detail: format!(
                        "Footer is {} B ({:.1}% of total {} B file), inflating initial metadata fetch latency.",
                        map.footer_len, footer_pct, map.file_size
                    ),
                    remediation: "Reduce row-group count, disable redundant per-column string statistics on high-cardinality blobs, or split ultra-wide schemas.".into(),
                    file_name: fname.clone(),
                });
            }
        }

        // 15. SKEWED_ROW_GROUP_SIZES
        if map.num_row_groups >= 8 {
            let mut sizes: Vec<u64> = map
                .row_groups
                .iter()
                .map(|rg| rg.total_compressed_bytes)
                .collect();
            if let Some(median) = median_u64(&mut sizes) {
                let max = sizes.iter().copied().max().unwrap_or(0);
                if median > 0 && max >= median.saturating_mul(4) {
                    out.push(Diagnostic {
                        code: "SKEWED_ROW_GROUP_SIZES".into(),
                        severity: DiagnosticSeverity::Warning,
                        title: "Highly skewed Parquet row-group sizes".into(),
                        detail: format!(
                            "{} has {} row groups whose largest compressed size ({} B) is {:.1}× the median ({} B).",
                            fa.file_name,
                            map.num_row_groups,
                            max,
                            max as f64 / median as f64,
                            median
                        ),
                        remediation: "Rewrite with more uniform row-group sizes so HTTP Range waves and worker tasks do not stall on a single oversized group.".into(),
                        file_name: fname.clone(),
                    });
                }
            }
        }

        // 16. BLOOM_FILTER_NOT_UTILIZED
        if map.has_bloom_filters
            && fa.category_breakdown.bloom_filter_bytes == 0
            && fa.total_row_groups > 0
            && fa.row_groups_touched * 10 >= fa.total_row_groups * 8
        {
            let bloom_cols: Vec<&str> = map
                .columns
                .iter()
                .filter(|c| c.has_bloom_filter)
                .take(3)
                .map(|c| c.name.as_str())
                .collect();
            let col_note = if bloom_cols.is_empty() {
                String::new()
            } else {
                format!(" Bloom filters exist on: {}.", bloom_cols.join(", "))
            };
            out.push(Diagnostic {
                code: "BLOOM_FILTER_NOT_UTILIZED".into(),
                severity: DiagnosticSeverity::Warning,
                title: "Bloom filters present but never fetched".into(),
                detail: format!(
                    "{} contains Bloom filters, yet the engine downloaded 0 Bloom-filter bytes while scanning {}/{} row groups.{col_note}",
                    fa.file_name, fa.row_groups_touched, fa.total_row_groups
                ),
                remediation: "Enable engine Bloom-filter probing for equality predicates, or drop unused filters if the query pattern cannot use them.".into(),
                file_name: fname.clone(),
            });
        }

        // 17. COLD_METADATA_AMPLIFICATION
        if map.file_size > 1024 * 1024 && fa.total_bytes_downloaded > 0 {
            let meta = fa.category_breakdown.metadata_bytes();
            if meta.saturating_mul(2) > fa.total_bytes_downloaded {
                let meta_pct = (meta as f64 / fa.total_bytes_downloaded as f64) * 100.0;
                out.push(Diagnostic {
                    code: "COLD_METADATA_AMPLIFICATION".into(),
                    severity: DiagnosticSeverity::Warning,
                    title: "Cold metadata dominates downloaded bytes".into(),
                    detail: format!(
                        "{} downloaded {} B of header/Bloom/PageIndex/footer metadata ({:.1}% of {} B total I/O) from a {} B file.",
                        fa.file_name, meta, meta_pct, fa.total_bytes_downloaded, map.file_size
                    ),
                    remediation: "Cache Parquet footers and Page Indexes across queries, compact small files, or reduce row-group count so metadata is amortized.".into(),
                    file_name: fname.clone(),
                });
            }
        }

        // 18. SELECT_STAR_WIDE_SCAN
        if query.is_some_and(query_projects_star) && map.num_columns >= 32 {
            let column_bytes: u64 = map.columns.iter().map(|c| c.total_compressed_bytes).sum();
            let downloaded_column_bytes: u64 =
                fa.columns.iter().map(|c| c.unique_bytes_downloaded).sum();
            if column_bytes > 0
                && downloaded_column_bytes.saturating_mul(10) >= column_bytes.saturating_mul(9)
            {
                let pct = (downloaded_column_bytes as f64 / column_bytes as f64) * 100.0;
                out.push(Diagnostic {
                    code: "SELECT_STAR_WIDE_SCAN".into(),
                    severity: DiagnosticSeverity::Warning,
                    title: "Wide SELECT * downloaded nearly every column".into(),
                    detail: format!(
                        "{} has {} columns; `SELECT *` uniquely fetched {} B of column data ({:.1}% of {} B compressed column bytes).",
                        fa.file_name,
                        map.num_columns,
                        downloaded_column_bytes,
                        pct,
                        column_bytes
                    ),
                    remediation: "Project only the columns the query needs. Wide `SELECT *` scans defeat Parquet column pruning and inflate S3 egress.".into(),
                    file_name: fname.clone(),
                });
            }
        }

        // 19. DICTIONARY_FALLBACK_BLOAT
        let mut bloated_cols: Vec<String> = Vec::new();
        for col_acc in &fa.columns {
            let projected = query_reads(query, &col_acc.column_name)
                .unwrap_or_else(|| !only_grazed_by_tail(col_acc, fa));
            if col_acc.bytes_downloaded == 0 || !projected {
                continue;
            }
            let mut dict_bytes = 0u64;
            let mut data_bytes = 0u64;
            for region in &map.regions {
                if region.column_index != Some(col_acc.column_index) {
                    continue;
                }
                match region.kind {
                    RegionKind::DictionaryPage => {
                        dict_bytes = dict_bytes.saturating_add(region.len())
                    }
                    RegionKind::DataPage => data_bytes = data_bytes.saturating_add(region.len()),
                    _ => {}
                }
            }
            if dict_bytes >= 4 * 1024 && dict_bytes > data_bytes {
                bloated_cols.push(format!(
                    "{} (dict {} B > data {} B)",
                    col_acc.column_name, dict_bytes, data_bytes
                ));
            }
        }
        if !bloated_cols.is_empty() {
            let shown = bloated_cols.iter().take(5).cloned().collect::<Vec<_>>();
            let extra = bloated_cols.len().saturating_sub(shown.len());
            let listed = if extra > 0 {
                format!("{}, and {extra} more", shown.join(", "))
            } else {
                shown.join(", ")
            };
            out.push(Diagnostic {
                code: "DICTIONARY_FALLBACK_BLOAT".into(),
                severity: DiagnosticSeverity::Warning,
                title: "Dictionary pages larger than data pages".into(),
                detail: format!(
                    "Projected column(s) wrote dictionary pages larger than their data pages: {listed}."
                ),
                remediation: "Disable dictionary encoding for high-cardinality columns, or rewrite with a codec/page size that keeps dictionaries smaller than the data pages they describe.".into(),
                file_name: fname,
            });
        }
    }

    out.sort_by(|a, b| {
        b.severity
            .cmp(&a.severity)
            .then_with(|| a.code.cmp(&b.code))
    });
    out
}

/// Evaluates the 4 table-level Apache Iceberg / Delta Lake HTTP I/O diagnostic rules
/// (completing the 22 rules: 18 Parquet file rules + 4 Lakehouse table rules).
pub fn evaluate_lakehouse_diagnostics(summary: &LakehouseSummary) -> Vec<Diagnostic> {
    evaluate_lakehouse_diagnostics_with_query(summary, None)
}

/// Evaluates lakehouse diagnostic rules, using `query` for clustering-key mismatch checks.
pub fn evaluate_lakehouse_diagnostics_with_query(
    summary: &LakehouseSummary,
    query: Option<&str>,
) -> Vec<Diagnostic> {
    let mut out = Vec::new();

    // 13. EXCESSIVE_METADATA_IO
    if summary.metadata_request_count >= 3 && summary.metadata_request_pct >= 25.0 {
        let sev = if summary.metadata_request_pct >= 50.0 {
            DiagnosticSeverity::Warning
        } else {
            DiagnosticSeverity::Info
        };
        out.push(Diagnostic {
            code: "EXCESSIVE_METADATA_IO".into(),
            severity: sev,
            title: format!("{} metadata/control-plane I/O dominates requests", summary.format.label()),
            detail: format!(
                "{} metadata HTTP request(s) ({:.1}% of total requests, {} B, {} causal wave(s)) were spent traversing {} manifests/logs before or alongside data reads.",
                summary.metadata_request_count,
                summary.metadata_request_pct,
                summary.metadata_bytes_downloaded,
                summary.metadata_waves,
                summary.format.label()
            ),
            remediation: "Compact Iceberg manifests (`rewrite_manifests`) or write a Delta Lake checkpoint (`CHECKPOINT`) to collapse serial control-plane RTT waves.".into(),
            file_name: None,
        });
    }

    // 14. ICEBERG_DELETE_AMPLIFICATION
    if summary.delete_file_request_count > 0 && summary.delete_file_bytes_downloaded > 0 {
        let total_bytes: u64 = summary.categories.iter().map(|c| c.bytes_downloaded).sum();
        if total_bytes > 0 && summary.delete_file_bytes_downloaded.saturating_mul(5) >= total_bytes
        {
            let del_pct =
                (summary.delete_file_bytes_downloaded as f64 / total_bytes as f64) * 100.0;
            out.push(Diagnostic {
                code: "ICEBERG_DELETE_AMPLIFICATION".into(),
                severity: DiagnosticSeverity::Warning,
                title: "Iceberg Merge-on-Read delete files inflate query egress".into(),
                detail: format!(
                    "{} Iceberg delete-file request(s) downloaded {} B ({:.1}% of total query bytes).",
                    summary.delete_file_request_count,
                    summary.delete_file_bytes_downloaded,
                    del_pct
                ),
                remediation: "Run Iceberg data compaction (`rewrite_data_files`) to fold positional and equality delete files back into base Parquet files.".into(),
                file_name: None,
            });
        }
    }

    // 20. DELTA_UNIFORM_MIXED_METADATA
    let has_delta = summary.categories.iter().any(|c| {
        matches!(
            c.category,
            crate::analyze::lakehouse::LakehouseRequestCategory::DeltaLogJson
                | crate::analyze::lakehouse::LakehouseRequestCategory::DeltaCheckpoint
        )
    });
    let has_iceberg = summary.categories.iter().any(|c| {
        matches!(
            c.category,
            crate::analyze::lakehouse::LakehouseRequestCategory::IcebergMetadataJson
                | crate::analyze::lakehouse::LakehouseRequestCategory::IcebergManifestList
                | crate::analyze::lakehouse::LakehouseRequestCategory::IcebergManifest
        )
    });
    if has_delta && has_iceberg {
        out.push(Diagnostic {
            code: "DELTA_UNIFORM_MIXED_METADATA".into(),
            severity: DiagnosticSeverity::Warning,
            title: "Delta UniForm table fetched both Delta and Iceberg metadata".into(),
            detail: "This trace downloaded Delta `_delta_log` objects and Iceberg metadata/manifests for the same table, which is the UniForm compatibility layout.".into(),
            remediation: "Read UniForm tables through one metadata path. Dual Delta+Iceberg planning doubles control-plane RTTs; pin the reader to Delta or Iceberg and compact unused metadata.".into(),
            file_name: None,
        });
    }

    // 21. LIQUID_CLUSTERING_WHERE_MISMATCH
    if matches!(
        summary.format,
        crate::analyze::lakehouse::LakehouseFormat::Delta
    ) && summary.data_files_total >= 2
        && summary.file_pruning_pct < 25.0
    {
        if let Some(sql) = query {
            let where_cols = extract_where_columns(sql);
            if !where_cols.is_empty() {
                out.push(Diagnostic {
                    code: "LIQUID_CLUSTERING_WHERE_MISMATCH".into(),
                    severity: DiagnosticSeverity::Warning,
                    title: "Delta query pruned few files for its WHERE columns".into(),
                    detail: format!(
                        "Delta table touched {}/{} data files ({:.1}% pruned) while filtering on {}.",
                        summary.data_files_touched,
                        summary.data_files_total,
                        summary.file_pruning_pct,
                        where_cols.join(", ")
                    ),
                    remediation: "Align Liquid Clustering keys with the query WHERE columns, or add Z-order/clustering on the selective predicates so Delta can skip unneeded files.".into(),
                    file_name: None,
                });
            }
        }
    }

    out
}

/// Last segment of a dotted Parquet leaf path (`user.address.zip` -> `zip`).
fn leaf_name(path: &str) -> &str {
    path.rsplit('.').next().unwrap_or(path)
}

/// Whether a speculative footer tail read alone explains the bytes fetched for this column.
fn only_grazed_by_tail(col: &ColumnAccessSummary, fa: &FileTraceAnalysis) -> bool {
    col.row_groups_touched <= 1
        && col.row_group_coverage.last().is_some_and(|&pct| pct > 0)
        && col.bytes_downloaded <= fa.tail_overread_bytes
}

/// Whether the SQL reads this column, or `None` when the text cannot settle it
/// (no SQL, or a `*` / `COLUMNS(...)` projection somewhere in the query).
fn query_reads(query: Option<&str>, column: &str) -> Option<bool> {
    let sql = query?.to_ascii_lowercase();
    find_sql_keyword(&sql, "select")?;
    let compact: String = sql.split_whitespace().collect();
    let mentioned = find_sql_keyword(&sql, &leaf_name(column).to_ascii_lowercase()).is_some();
    if !mentioned && (compact.replace("count(*)", "").contains('*') || compact.contains("columns("))
    {
        return None;
    }
    Some(mentioned)
}

fn extract_where_columns(sql: &str) -> Vec<String> {
    let lower = sql.to_ascii_lowercase();
    let Some(where_at) = find_sql_keyword(&lower, "where") else {
        return Vec::new();
    };
    let rest = &sql[where_at + 5..];
    let rest_lower = &lower[where_at + 5..];
    let end = ["group by", "order by", "limit", "having"]
        .iter()
        .filter_map(|kw| find_sql_keyword(rest_lower, kw))
        .min()
        .unwrap_or(rest.len());
    let clause = &rest[..end];
    let mut cols = Vec::new();
    for token in clause.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.')) {
        if token.is_empty()
            || !token
                .chars()
                .next()
                .is_some_and(|ch| ch.is_ascii_alphabetic() || ch == '_')
        {
            continue;
        }
        let ident = token.rsplit('.').next().unwrap_or(token);
        let skip = [
            "and", "or", "not", "in", "is", "null", "between", "like", "true", "false",
        ];
        if !skip.iter().any(|s| ident.eq_ignore_ascii_case(s))
            && !cols.iter().any(|c: &String| c.eq_ignore_ascii_case(ident))
        {
            cols.push(ident.to_string());
        }
    }
    cols
}

/// True when the SELECT list projects `*` or `table.*` rather than `COUNT(*)`.
fn query_projects_star(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    let Some(select_at) = find_sql_keyword(&lower, "select") else {
        return false;
    };
    let after_select = select_at + 6;
    let from_at = find_sql_keyword(&lower[after_select..], "from")
        .map(|idx| after_select + idx)
        .unwrap_or(lower.len());
    lower[after_select..from_at].split(',').any(|item| {
        let token = item.trim();
        token == "*" || token.ends_with(".*")
    })
}

fn find_sql_keyword(haystack_lower: &str, keyword: &str) -> Option<usize> {
    let bytes = haystack_lower.as_bytes();
    let key = keyword.as_bytes();
    let mut i = 0usize;
    while i + key.len() <= bytes.len() {
        if &bytes[i..i + key.len()] == key {
            let before_ok = i == 0 || !is_sql_ident_byte(bytes[i - 1]);
            let after = i + key.len();
            let after_ok = after == bytes.len() || !is_sql_ident_byte(bytes[after]);
            if before_ok && after_ok {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

fn is_sql_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn median_u64(values: &mut [u64]) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        Some(values[mid])
    } else {
        Some(values[mid - 1].saturating_add(values[mid]) / 2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyze::metrics::{
        ColumnAccessSummary, FileTraceAnalysis, RegionCategoryBreakdown, RequestSizeStats,
    };
    use crate::parquet_map::{
        ByteRegion, ColumnChunkSummary, ColumnInfo, RegionKind, RowGroupInfo,
    };

    fn dummy_map(num_rgs: usize, rg_bytes: u64, footer_len: u64, codec: &str) -> ParquetFileMap {
        let file_size = (num_rgs as u64) * rg_bytes + footer_len + 12;
        ParquetFileMap {
            file_name: "test.parquet".into(),
            file_size,
            sha256: "deadbeef".into(),
            num_rows: (num_rgs as u64) * 1000,
            num_row_groups: num_rgs,
            num_columns: 1,
            created_by: None,
            format_version: 2,
            footer_offset: file_size - footer_len - 8,
            footer_len,
            has_page_index: true,
            has_bloom_filters: false,
            columns: vec![ColumnInfo {
                index: 0,
                name: "payload".into(),
                physical_type: "BYTE_ARRAY".into(),
                logical_type: None,
                total_compressed_bytes: (num_rgs as u64) * rg_bytes,
                total_uncompressed_bytes: (num_rgs as u64) * rg_bytes,
                has_bloom_filter: false,
                has_page_index: true,
                boundary_order: Some("UNORDERED".into()),
            }],
            row_groups: (0..num_rgs)
                .map(|i| RowGroupInfo {
                    index: i,
                    num_rows: 1000,
                    total_compressed_bytes: rg_bytes,
                    total_uncompressed_bytes: rg_bytes,
                    start_offset: 4 + (i as u64) * rg_bytes,
                    end_offset: 4 + ((i + 1) as u64) * rg_bytes,
                })
                .collect(),
            chunks: vec![ColumnChunkSummary {
                row_group: 0,
                column_index: 0,
                column_name: "payload".into(),
                start_offset: 4,
                end_offset: 4 + rg_bytes,
                compressed_bytes: rg_bytes,
                uncompressed_bytes: rg_bytes,
                compression: codec.into(),
                num_values: 1000,
                has_dictionary: false,
                has_bloom_filter: false,
                has_page_index: true,
                page_count: 1,
                min_value: None,
                max_value: None,
                null_count: None,
                boundary_order: Some("UNORDERED".into()),
            }],
            regions: Vec::new(),
        }
    }

    #[test]
    fn fires_new_diagnostic_rules_precisely() {
        let map = dummy_map(20, 32 * 1024, 128 * 1024, "UNCOMPRESSED");
        let fa = FileTraceAnalysis {
            file_name: "test.parquet".into(),
            file_size: map.file_size,
            total_bytes_downloaded: 400 * 1024,
            unique_bytes_downloaded: 400 * 1024,
            overlap_bytes: 0,
            overlap_pct: 0.0,
            file_coverage_pct: 50.0,
            duplicate_range_count: 0,
            http_request_count: 5,
            head_request_count: 1,
            ranged_get_count: 4,
            full_get_count: 0,
            aborted_request_count: 0,
            unique_connections: 1,
            max_concurrency: 1,
            serial_waves: 5,
            row_groups_touched: 18,
            total_row_groups: 20,
            row_group_pruning_pct: 10.0,
            pages_touched: 18,
            total_pages: 20,
            page_pruning_pct: 10.0,
            tail_overread_bytes: 0,
            coalescing_gap_bytes: 80 * 1024,
            category_breakdown: RegionCategoryBreakdown::default(),
            request_sizes: RequestSizeStats::default(),
            columns: vec![ColumnAccessSummary {
                column_index: 0,
                column_name: "payload".into(),
                total_compressed_bytes: 20 * 32 * 1024,
                bytes_downloaded: 400 * 1024,
                unique_bytes_downloaded: 400 * 1024,
                overlap_bytes: 0,
                row_groups_touched: 18,
                total_row_groups: 20,
                coverage_pct: 62.5,
                row_group_coverage: vec![100; 20],
            }],
            row_groups: Vec::new(),
            overlapping_segments: Vec::new(),
        };

        let diags = evaluate_diagnostics(&[map], &[fa]);
        let codes: Vec<&str> = diags.iter().map(|d| d.code.as_str()).collect();
        assert!(codes.contains(&"WIDE_COALESCING_GAP"), "got {codes:?}");
        assert!(
            codes.contains(&"UNCOMPRESSED_LARGE_COLUMN"),
            "got {codes:?}"
        );
        assert!(codes.contains(&"TINY_ROW_GROUPS"), "got {codes:?}");
        assert!(codes.contains(&"EXCESSIVE_FOOTER_RATIO"), "got {codes:?}");
        assert!(codes.contains(&"POOR_ROW_GROUP_PRUNING"), "got {codes:?}");
        assert!(
            !codes.contains(&"SKEWED_ROW_GROUP_SIZES"),
            "uniform row groups must not fire skew: {codes:?}"
        );
    }

    fn dummy_analysis(
        map: &ParquetFileMap,
        downloaded: u64,
        rgs_touched: usize,
    ) -> FileTraceAnalysis {
        FileTraceAnalysis {
            file_name: map.file_name.clone(),
            file_size: map.file_size,
            total_bytes_downloaded: downloaded,
            unique_bytes_downloaded: downloaded,
            overlap_bytes: 0,
            overlap_pct: 0.0,
            file_coverage_pct: 50.0,
            duplicate_range_count: 0,
            http_request_count: 5,
            head_request_count: 1,
            ranged_get_count: 4,
            full_get_count: 0,
            aborted_request_count: 0,
            unique_connections: 1,
            max_concurrency: 1,
            serial_waves: 5,
            row_groups_touched: rgs_touched,
            total_row_groups: map.num_row_groups,
            row_group_pruning_pct: 10.0,
            pages_touched: rgs_touched,
            total_pages: map.num_row_groups,
            page_pruning_pct: 10.0,
            tail_overread_bytes: 0,
            coalescing_gap_bytes: 0,
            category_breakdown: RegionCategoryBreakdown::default(),
            request_sizes: RequestSizeStats::default(),
            columns: Vec::new(),
            row_groups: Vec::new(),
            overlapping_segments: Vec::new(),
        }
    }

    #[test]
    fn fires_skewed_bloom_and_cold_metadata_rules() {
        let mut skew_map = dummy_map(8, 64 * 1024, 8 * 1024, "SNAPPY");
        skew_map.row_groups[7].total_compressed_bytes = 512 * 1024;
        let skew_fa = dummy_analysis(&skew_map, 200 * 1024, 2);
        let skew_codes: Vec<String> = evaluate_diagnostics(&[skew_map], &[skew_fa])
            .into_iter()
            .map(|d| d.code)
            .collect();
        assert!(
            skew_codes.iter().any(|c| c == "SKEWED_ROW_GROUP_SIZES"),
            "got {skew_codes:?}"
        );

        let mut bloom_map = dummy_map(10, 64 * 1024, 8 * 1024, "SNAPPY");
        bloom_map.has_bloom_filters = true;
        bloom_map.columns[0].has_bloom_filter = true;
        bloom_map.columns[0].name = "order_id".into();
        let bloom_fa = dummy_analysis(&bloom_map, 300 * 1024, 9);
        let bloom_codes: Vec<String> = evaluate_diagnostics(&[bloom_map], &[bloom_fa])
            .into_iter()
            .map(|d| d.code)
            .collect();
        assert!(
            bloom_codes.iter().any(|c| c == "BLOOM_FILTER_NOT_UTILIZED"),
            "got {bloom_codes:?}"
        );

        let mut meta_map = dummy_map(8, 200 * 1024, 8 * 1024, "SNAPPY");
        meta_map.file_size = 2 * 1024 * 1024;
        let mut meta_fa = dummy_analysis(&meta_map, 400 * 1024, 2);
        meta_fa.category_breakdown.footer_bytes = 220 * 1024;
        meta_fa.category_breakdown.page_index_bytes = 20 * 1024;
        meta_fa.category_breakdown.data_page_bytes = 160 * 1024;
        let meta_codes: Vec<String> = evaluate_diagnostics(&[meta_map], &[meta_fa])
            .into_iter()
            .map(|d| d.code)
            .collect();
        assert!(
            meta_codes
                .iter()
                .any(|c| c == "COLD_METADATA_AMPLIFICATION"),
            "got {meta_codes:?}"
        );
    }

    #[test]
    fn query_projects_star_ignores_count_star() {
        assert!(query_projects_star("SELECT * FROM data"));
        assert!(query_projects_star("select data.* from data"));
        assert!(!query_projects_star(
            "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115"
        ));
        assert!(!query_projects_star(
            "SELECT order_id, event_date, amount FROM data"
        ));
    }

    fn wide_star_fixture() -> (ParquetFileMap, FileTraceAnalysis) {
        let mut map = dummy_map(4, 64 * 1024, 8 * 1024, "SNAPPY");
        map.num_columns = 32;
        map.columns = (0..32)
            .map(|i| ColumnInfo {
                index: i,
                name: format!("c{i}"),
                physical_type: "INT64".into(),
                logical_type: None,
                total_compressed_bytes: 32 * 1024,
                total_uncompressed_bytes: 32 * 1024,
                has_bloom_filter: false,
                has_page_index: true,
                boundary_order: Some("UNORDERED".into()),
            })
            .collect();
        let mut fa = dummy_analysis(&map, 32 * 32 * 1024, 4);
        fa.columns = (0..32)
            .map(|i| ColumnAccessSummary {
                column_index: i,
                column_name: format!("c{i}"),
                total_compressed_bytes: 32 * 1024,
                bytes_downloaded: 32 * 1024,
                unique_bytes_downloaded: 32 * 1024,
                overlap_bytes: 0,
                row_groups_touched: 4,
                total_row_groups: 4,
                coverage_pct: 100.0,
                row_group_coverage: vec![100; 4],
            })
            .collect();
        (map, fa)
    }

    #[test]
    fn fires_select_star_wide_scan_and_dictionary_fallback() {
        let (wide_map, wide_fa) = wide_star_fixture();
        let star_codes: Vec<String> = evaluate_diagnostics_with_query(
            std::slice::from_ref(&wide_map),
            std::slice::from_ref(&wide_fa),
            Some("SELECT * FROM data"),
        )
        .into_iter()
        .map(|d| d.code)
        .collect();
        assert!(
            star_codes.iter().any(|c| c == "SELECT_STAR_WIDE_SCAN"),
            "got {star_codes:?}"
        );
        let count_codes: Vec<String> = evaluate_diagnostics_with_query(
            &[wide_map],
            &[wide_fa],
            Some("SELECT COUNT(*) FROM data"),
        )
        .into_iter()
        .map(|d| d.code)
        .collect();
        assert!(
            !count_codes.iter().any(|c| c == "SELECT_STAR_WIDE_SCAN"),
            "COUNT(*) must not fire SELECT_STAR_WIDE_SCAN: {count_codes:?}"
        );

        let mut dict_map = dummy_map(2, 64 * 1024, 8 * 1024, "SNAPPY");
        dict_map.regions = vec![
            ByteRegion {
                start: 4,
                end: 4 + 12 * 1024,
                kind: RegionKind::DictionaryPage,
                row_group: Some(0),
                column_index: Some(0),
                column_name: Some("payload".into()),
                page_index: None,
                compression: Some("SNAPPY".into()),
                uncompressed_bytes: Some(12 * 1024),
                row_count: None,
                min_value: None,
                max_value: None,
                null_count: None,
                is_null_page: None,
            },
            ByteRegion {
                start: 4 + 12 * 1024,
                end: 4 + 16 * 1024,
                kind: RegionKind::DataPage,
                row_group: Some(0),
                column_index: Some(0),
                column_name: Some("payload".into()),
                page_index: Some(0),
                compression: Some("SNAPPY".into()),
                uncompressed_bytes: Some(4 * 1024),
                row_count: Some(1000),
                min_value: None,
                max_value: None,
                null_count: None,
                is_null_page: None,
            },
        ];
        let mut dict_fa = dummy_analysis(&dict_map, 16 * 1024, 1);
        dict_fa.columns = vec![ColumnAccessSummary {
            column_index: 0,
            column_name: "payload".into(),
            total_compressed_bytes: 16 * 1024,
            bytes_downloaded: 16 * 1024,
            unique_bytes_downloaded: 16 * 1024,
            overlap_bytes: 0,
            row_groups_touched: 1,
            total_row_groups: 2,
            coverage_pct: 100.0,
            row_group_coverage: vec![100, 0],
        }];
        let dict_codes: Vec<String> = evaluate_diagnostics(
            std::slice::from_ref(&dict_map),
            std::slice::from_ref(&dict_fa),
        )
        .into_iter()
        .map(|d| d.code)
        .collect();
        assert!(
            dict_codes.iter().any(|c| c == "DICTIONARY_FALLBACK_BLOAT"),
            "got {dict_codes:?}"
        );

        // Coalesced reads can sweep a column the SQL never names.
        let swept = |sql: &str| {
            evaluate_diagnostics_with_query(
                std::slice::from_ref(&dict_map),
                std::slice::from_ref(&dict_fa),
                Some(sql),
            )
            .iter()
            .any(|d| d.code == "DICTIONARY_FALLBACK_BLOAT")
        };
        assert!(!swept("SELECT COUNT(*) FROM data WHERE id = 1"));
        assert!(swept("SELECT COUNT(*) FROM (SELECT * FROM data)"));
        assert!(swept("live proxy (https://example.com)"));

        // The same bytes, but only grazed by a speculative footer read of the last row group.
        dict_fa.tail_overread_bytes = 16 * 1024;
        dict_fa.columns[0].row_group_coverage = vec![0, 100];
        let flagged = |sql: Option<&str>| {
            evaluate_diagnostics_with_query(
                std::slice::from_ref(&dict_map),
                std::slice::from_ref(&dict_fa),
                sql,
            )
            .iter()
            .any(|d| d.code == "DICTIONARY_FALLBACK_BLOAT")
        };
        assert!(!flagged(Some("SELECT COUNT(*) FROM data WHERE id = 1")));
        assert!(!flagged(None));
        assert!(flagged(Some("SELECT MAX(payload) FROM data")));
        assert!(!flagged(Some("SELECT * FROM data")));
    }

    #[test]
    fn missing_statistics_flags_bare_files_and_bare_filter_columns() {
        let mut map = dummy_map(4, 100 * 1024, 1024, "SNAPPY");
        let mut key = map.columns[0].clone();
        (key.index, key.name) = (1, "event_date".into());
        map.columns.push(key);
        let mut key_chunk = map.chunks[0].clone();
        (key_chunk.column_index, key_chunk.column_name) = (1, "event_date".into());
        map.chunks.push(key_chunk);
        let find = |map: &ParquetFileMap, sql: &str| {
            let fa = dummy_analysis(map, 1024, 1);
            evaluate_diagnostics_with_query(std::slice::from_ref(map), &[fa], Some(sql))
                .into_iter()
                .find(|d| d.code == "MISSING_STATISTICS")
        };
        let by_date = "SELECT COUNT(*) FROM data WHERE event_date = 1";
        assert!(find(&map, by_date).unwrap().detail.contains("any column"));

        map.chunks[0].min_value = Some("a".into());
        let partial = find(&map, by_date).unwrap();
        assert!(partial.detail.contains("filter column(s) event_date"));
        assert!(find(&map, "SELECT COUNT(*) FROM data").is_none());

        map.chunks[1].min_value = Some("1".into());
        assert!(find(&map, by_date).is_none());
    }

    #[test]
    fn poor_pruning_names_the_unsorted_filter_column() {
        let mut map = dummy_map(8, 100 * 1024, 1024, "SNAPPY");
        let mut key = map.columns[0].clone();
        key.name = "event_date".into();
        map.columns.push(key);
        let mut fa = dummy_analysis(&map, 512 * 1024, 8);
        fa.row_groups_touched = 8;
        let diags = evaluate_diagnostics_with_query(
            &[map],
            &[fa],
            Some("SELECT COUNT(*) FROM data WHERE event_date = 20250115"),
        );
        let found = diags
            .iter()
            .find(|d| d.code == "POOR_ROW_GROUP_PRUNING")
            .unwrap();
        assert!(found
            .detail
            .contains("not sorted in this file: event_date."));
        assert!(found
            .remediation
            .contains("Sort the Parquet file by event_date"));
    }

    fn lakehouse_summary(
        format: crate::analyze::lakehouse::LakehouseFormat,
        categories: Vec<crate::analyze::lakehouse::LakehouseRequestCategory>,
        files_total: usize,
        files_touched: usize,
    ) -> crate::analyze::lakehouse::LakehouseSummary {
        let pruning = if files_total == 0 {
            0.0
        } else {
            ((files_total.saturating_sub(files_touched)) as f64 / files_total as f64) * 100.0
        };
        crate::analyze::lakehouse::LakehouseSummary {
            format,
            data_files_total: files_total,
            data_files_touched: files_touched,
            file_pruning_pct: pruning,
            metadata_request_count: categories.len(),
            metadata_bytes_downloaded: 1024,
            metadata_waves: 1,
            metadata_request_pct: 10.0,
            metadata_bytes_pct: 10.0,
            delete_file_request_count: 0,
            delete_file_bytes_downloaded: 0,
            categories: categories
                .into_iter()
                .map(
                    |category| crate::analyze::lakehouse::LakehouseCategoryStats {
                        category,
                        request_count: 1,
                        bytes_downloaded: 512,
                        causal_waves: 1,
                    },
                )
                .collect(),
        }
    }

    #[test]
    fn fires_delta_uniform_and_liquid_clustering_rules() {
        let uniform = lakehouse_summary(
            crate::analyze::lakehouse::LakehouseFormat::Delta,
            vec![
                crate::analyze::lakehouse::LakehouseRequestCategory::DeltaLogJson,
                crate::analyze::lakehouse::LakehouseRequestCategory::IcebergMetadataJson,
            ],
            4,
            4,
        );
        let uniform_codes: Vec<String> = evaluate_lakehouse_diagnostics(&uniform)
            .into_iter()
            .map(|d| d.code)
            .collect();
        assert!(
            uniform_codes
                .iter()
                .any(|c| c == "DELTA_UNIFORM_MIXED_METADATA"),
            "got {uniform_codes:?}"
        );

        let clustered = lakehouse_summary(
            crate::analyze::lakehouse::LakehouseFormat::Delta,
            vec![crate::analyze::lakehouse::LakehouseRequestCategory::DeltaLogJson],
            8,
            8,
        );
        let mismatch_codes: Vec<String> = evaluate_lakehouse_diagnostics_with_query(
            &clustered,
            Some("SELECT COUNT(*) FROM data WHERE tenant_id = 7"),
        )
        .into_iter()
        .map(|d| d.code)
        .collect();
        assert!(
            mismatch_codes
                .iter()
                .any(|c| c == "LIQUID_CLUSTERING_WHERE_MISMATCH"),
            "got {mismatch_codes:?}"
        );
        let no_where: Vec<String> = evaluate_lakehouse_diagnostics_with_query(
            &clustered,
            Some("SELECT COUNT(*) FROM data"),
        )
        .into_iter()
        .map(|d| d.code)
        .collect();
        assert!(
            !no_where
                .iter()
                .any(|c| c == "LIQUID_CLUSTERING_WHERE_MISMATCH"),
            "queries without WHERE must not fire clustering mismatch: {no_where:?}"
        );
        assert_eq!(
            extract_where_columns(
                "SELECT * FROM data WHERE tenant_id = 7 AND event_date = 20250115"
            ),
            vec!["tenant_id".to_string(), "event_date".to_string()]
        );
    }
}
