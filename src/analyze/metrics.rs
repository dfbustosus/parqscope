//! Per-file and aggregate Parquet I/O metrics computed from a trace.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::analyze::diagnostics::{
    evaluate_diagnostics_with_query, evaluate_lakehouse_diagnostics_with_query, Diagnostic,
};
use crate::analyze::intervals::{
    analyze_overlaps, attribute_to_regions, causal_serial_waves, effective_delivered_ranges,
    max_concurrency, OverlapSegment,
};
use crate::analyze::lakehouse::{analyze_lakehouse, LakehouseSummary};
use crate::parquet_map::{ParquetFileMap, RegionKind};
use crate::trace::events::{ByteRange, HttpRequestEvent};

/// Exact delivered byte breakdown across Parquet structural categories.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct RegionCategoryBreakdown {
    /// Leading `"PAR1"` magic bytes fetched.
    pub header_bytes: u64,
    /// Dictionary page bytes fetched.
    pub dictionary_bytes: u64,
    /// Data page bytes fetched.
    pub data_page_bytes: u64,
    /// Split-block Bloom filter bytes fetched.
    pub bloom_filter_bytes: u64,
    /// `ColumnIndex` + `OffsetIndex` bytes fetched.
    pub page_index_bytes: u64,
    /// Thrift `FileMetaData` footer + trailing 8-byte length/magic fetched.
    pub footer_bytes: u64,
    /// Alignment padding / unmapped gaps inside the file.
    pub padding_bytes: u64,
    /// Any bytes delivered outside `[0, file_size)` (normally 0).
    pub out_of_bounds_bytes: u64,
}

impl RegionCategoryBreakdown {
    /// Total bytes across all categories (equals total delivered bytes).
    pub const fn total(&self) -> u64 {
        self.header_bytes
            + self.dictionary_bytes
            + self.data_page_bytes
            + self.bloom_filter_bytes
            + self.page_index_bytes
            + self.footer_bytes
            + self.padding_bytes
            + self.out_of_bounds_bytes
    }

    /// Total metadata bytes (header + bloom + page index + footer).
    pub const fn metadata_bytes(&self) -> u64 {
        self.header_bytes + self.bloom_filter_bytes + self.page_index_bytes + self.footer_bytes
    }

    /// Total column data bytes (dictionary + data pages).
    pub const fn column_data_bytes(&self) -> u64 {
        self.dictionary_bytes + self.data_page_bytes
    }
}

/// Request payload size distribution across GET requests.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RequestSizeStats {
    /// Smallest GET request delivered bytes.
    pub min_bytes: u64,
    /// Median GET request delivered bytes.
    pub median_bytes: u64,
    /// 95th percentile GET request delivered bytes.
    pub p95_bytes: u64,
    /// Largest GET request delivered bytes.
    pub max_bytes: u64,
    /// Arithmetic mean GET request delivered bytes.
    pub mean_bytes: f64,
}

/// Per-column download and row-group access summary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnAccessSummary {
    /// Zero-based leaf column index.
    pub column_index: usize,
    /// Dot-separated leaf column name.
    pub column_name: String,
    /// Total compressed bytes of this column across the file.
    pub total_compressed_bytes: u64,
    /// Total bytes downloaded from this column (including overlaps).
    pub bytes_downloaded: u64,
    /// Unique bytes downloaded from this column.
    pub unique_bytes_downloaded: u64,
    /// Redundant overlapping bytes downloaded from this column.
    pub overlap_bytes: u64,
    /// Number of row groups touched for this column.
    pub row_groups_touched: usize,
    /// Total row groups in the file.
    pub total_row_groups: usize,
    /// Percentage of the column's compressed bytes uniquely fetched (`0.0..=100.0`).
    pub coverage_pct: f64,
    /// Per-row-group coverage percentages (`0..=100`) used for block maps and 2D heatmaps.
    pub row_group_coverage: Vec<u8>,
}

/// Per-row-group download summary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RowGroupAccessSummary {
    /// Zero-based row group index.
    pub row_group: usize,
    /// Logical rows in this row group.
    pub num_rows: u64,
    /// Total compressed bytes across all columns in this row group.
    pub total_compressed_bytes: u64,
    /// Total bytes downloaded from this row group.
    pub bytes_downloaded: u64,
    /// Unique bytes downloaded from this row group.
    pub unique_bytes_downloaded: u64,
    /// Distinct columns touched in this row group.
    pub columns_touched: usize,
    /// Total leaf columns in the file.
    pub total_columns: usize,
    /// Percentage of row group compressed bytes uniquely fetched (`0.0..=100.0`).
    pub coverage_pct: f64,
    /// True if any column chunk in this row group was fetched.
    pub touched: bool,
}

/// Complete I/O analysis for a single Parquet file inside a trace.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FileTraceAnalysis {
    /// Logical file name.
    pub file_name: String,
    /// Total file size in bytes.
    pub file_size: u64,
    /// Total delivered bytes (sum across all requests, including overlaps).
    pub total_bytes_downloaded: u64,
    /// Unique bytes delivered (union of all delivered intervals).
    pub unique_bytes_downloaded: u64,
    /// Redundant overlapping bytes (`total - unique`).
    pub overlap_bytes: u64,
    /// Overlap percentage (`overlap_bytes / total_bytes_downloaded * 100`).
    pub overlap_pct: f64,
    /// Percentage of the total file uniquely downloaded.
    pub file_coverage_pct: f64,
    /// Count of exact duplicate byte ranges fetched more than once.
    pub duplicate_range_count: usize,
    /// Total HTTP requests issued for this file (`HEAD` + `GET`).
    pub http_request_count: usize,
    /// Number of `HEAD` requests.
    pub head_request_count: usize,
    /// Number of ranged `GET` (`206`) requests.
    pub ranged_get_count: usize,
    /// Number of full unranged `GET` (`200`) requests.
    pub full_get_count: usize,
    /// Number of responses aborted by the client before completion.
    pub aborted_request_count: usize,
    /// Distinct TCP connections used (`1` indicates full keep-alive reuse).
    pub unique_connections: usize,
    /// Peak concurrent in-flight HTTP requests.
    pub max_concurrency: usize,
    /// Exact number of causally sequential HTTP round-trip waves on the critical path.
    #[serde(default)]
    pub serial_waves: usize,
    /// Number of row groups touched by at least one column read.
    pub row_groups_touched: usize,
    /// Total row groups in the file.
    pub total_row_groups: usize,
    /// Row-group pruning percentage (`(1 - touched / total) * 100`).
    pub row_group_pruning_pct: f64,
    /// Number of individual data page regions touched.
    pub pages_touched: usize,
    /// Total data page regions in the file.
    pub total_pages: usize,
    /// Page-level pruning percentage.
    pub page_pruning_pct: f64,
    /// Non-metadata bytes downloaded during speculative tail-reads that touched the footer.
    pub tail_overread_bytes: u64,
    /// Bytes swept across physical inter-chunk gaps or proven unprojected bystander columns inside coalesced Range reads.
    #[serde(default)]
    pub coalescing_gap_bytes: u64,
    /// Structural byte category breakdown.
    pub category_breakdown: RegionCategoryBreakdown,
    /// GET request payload size percentiles.
    pub request_sizes: RequestSizeStats,
    /// Per-column access summaries.
    pub columns: Vec<ColumnAccessSummary>,
    /// Per-row-group access summaries.
    pub row_groups: Vec<RowGroupAccessSummary>,
    /// Contiguous byte segments downloaded `>= 2` times.
    pub overlapping_segments: Vec<OverlapSegment>,
}

/// Top-level aggregate analysis attached to a [`crate::trace::TraceReport`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraceAnalysis {
    /// Sum of file sizes across all traced Parquet files.
    pub total_file_bytes: u64,
    /// Total bytes downloaded across all files.
    pub total_bytes_downloaded: u64,
    /// Unique bytes downloaded across all files.
    pub unique_bytes_downloaded: u64,
    /// Redundant overlapping bytes across all files.
    pub overlap_bytes: u64,
    /// Aggregate overlap percentage.
    pub overlap_pct: f64,
    /// Percentage of total dataset size downloaded.
    pub dataset_coverage_pct: f64,
    /// Total HTTP requests across all files.
    pub http_request_count: usize,
    /// Total full unranged `GET` (`200`) scans.
    pub full_get_count: usize,
    /// Total aborted responses.
    pub aborted_request_count: usize,
    /// Aggregate row groups touched across all files.
    pub row_groups_touched: usize,
    /// Aggregate total row groups across all files.
    pub total_row_groups: usize,
    /// Aggregate row-group pruning percentage.
    pub row_group_pruning_pct: f64,
    /// Aggregate byte breakdown by Parquet structural category.
    pub category_breakdown: RegionCategoryBreakdown,
    /// Exact number of causally sequential HTTP round-trip waves across the trace.
    #[serde(default)]
    pub serial_waves: usize,
    /// Aggregate bytes swept across coalescing gaps across all files.
    #[serde(default)]
    pub coalescing_gap_bytes: u64,
    /// Projected cloud wall-clock RTT overhead (ms) assuming 20 ms S3 RTT across causal sequential waves.
    pub projected_s3_rtt_ms: u64,
    /// Per-file detailed analyses.
    pub files: Vec<FileTraceAnalysis>,
    /// Table-level multi-file, Apache Iceberg, or Delta Lake HTTP I/O attribution (when present).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lakehouse: Option<LakehouseSummary>,
    /// Automated diagnostic findings and remediation hints.
    pub diagnostics: Vec<Diagnostic>,
}

/// Analyzes HTTP request events against one or more decoded [`ParquetFileMap`]s.
pub fn analyze_trace(files: &[ParquetFileMap], requests: &[HttpRequestEvent]) -> TraceAnalysis {
    analyze_trace_with_query(files, requests, None)
}

/// Analyzes a trace and evaluates SQL-aware diagnostic rules such as `SELECT_STAR_WIDE_SCAN`.
pub fn analyze_trace_with_query(
    files: &[ParquetFileMap],
    requests: &[HttpRequestEvent],
    query: Option<&str>,
) -> TraceAnalysis {
    let mut by_file: BTreeMap<&str, Vec<&HttpRequestEvent>> = BTreeMap::new();
    for req in requests {
        by_file.entry(req.path.as_str()).or_default().push(req);
    }

    let mut file_analyses = Vec::with_capacity(files.len());
    for file_map in files {
        let file_reqs = by_file
            .get(file_map.file_name.as_str())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        file_analyses.push(analyze_single_file(file_map, file_reqs));
    }

    let total_file_bytes: u64 = file_analyses.iter().map(|f| f.file_size).sum();
    let total_bytes_downloaded: u64 = file_analyses.iter().map(|f| f.total_bytes_downloaded).sum();
    let unique_bytes_downloaded: u64 = file_analyses
        .iter()
        .map(|f| f.unique_bytes_downloaded)
        .sum();
    let overlap_bytes = total_bytes_downloaded.saturating_sub(unique_bytes_downloaded);
    let overlap_pct = pct(overlap_bytes, total_bytes_downloaded);
    let dataset_coverage_pct = pct(unique_bytes_downloaded, total_file_bytes);
    let http_request_count: usize = file_analyses.iter().map(|f| f.http_request_count).sum();
    let full_get_count: usize = file_analyses.iter().map(|f| f.full_get_count).sum();
    let aborted_request_count: usize = file_analyses.iter().map(|f| f.aborted_request_count).sum();
    let row_groups_touched: usize = file_analyses.iter().map(|f| f.row_groups_touched).sum();
    let total_row_groups: usize = file_analyses.iter().map(|f| f.total_row_groups).sum();
    let row_group_pruning_pct = if total_row_groups == 0 {
        0.0
    } else {
        pct(
            (total_row_groups.saturating_sub(row_groups_touched)) as u64,
            total_row_groups as u64,
        )
    };

    let mut category_breakdown = RegionCategoryBreakdown::default();
    for fa in &file_analyses {
        let b = &fa.category_breakdown;
        category_breakdown.header_bytes += b.header_bytes;
        category_breakdown.dictionary_bytes += b.dictionary_bytes;
        category_breakdown.data_page_bytes += b.data_page_bytes;
        category_breakdown.bloom_filter_bytes += b.bloom_filter_bytes;
        category_breakdown.page_index_bytes += b.page_index_bytes;
        category_breakdown.footer_bytes += b.footer_bytes;
        category_breakdown.padding_bytes += b.padding_bytes;
        category_breakdown.out_of_bounds_bytes += b.out_of_bounds_bytes;
    }

    let serial_waves = causal_serial_waves(requests);
    let coalescing_gap_bytes: u64 = file_analyses.iter().map(|f| f.coalescing_gap_bytes).sum();
    let projected_s3_rtt_ms = (serial_waves as u64).saturating_mul(20);
    let lakehouse = analyze_lakehouse(files, requests);

    let mut diagnostics = evaluate_diagnostics_with_query(files, &file_analyses, query);
    if let Some(ref lh) = lakehouse {
        diagnostics.extend(evaluate_lakehouse_diagnostics_with_query(lh, query));
        diagnostics.sort_by(|a, b| {
            b.severity
                .cmp(&a.severity)
                .then_with(|| a.code.cmp(&b.code))
        });
    }

    TraceAnalysis {
        total_file_bytes,
        total_bytes_downloaded,
        unique_bytes_downloaded,
        overlap_bytes,
        overlap_pct,
        dataset_coverage_pct,
        http_request_count,
        full_get_count,
        aborted_request_count,
        row_groups_touched,
        total_row_groups,
        row_group_pruning_pct,
        category_breakdown,
        serial_waves,
        coalescing_gap_bytes,
        projected_s3_rtt_ms,
        files: file_analyses,
        lakehouse,
        diagnostics,
    }
}

fn analyze_single_file(file_map: &ParquetFileMap, reqs: &[&HttpRequestEvent]) -> FileTraceAnalysis {
    let owned_reqs: Vec<HttpRequestEvent> = reqs.iter().map(|r| (*r).clone()).collect();
    let mut delivered_items: Vec<(u64, ByteRange)> = Vec::new();
    let mut get_sizes: Vec<u64> = Vec::new();
    let mut connections: BTreeSet<u64> = BTreeSet::new();
    let mut head_count = 0usize;
    let mut ranged_get_count = 0usize;
    let mut full_get_count = 0usize;
    let mut aborted_count = 0usize;
    let mut tail_overread_bytes = 0_u64;

    for req in reqs {
        connections.insert(req.connection_id);
        if req.aborted {
            aborted_count += 1;
        }
        if req.method.eq_ignore_ascii_case("HEAD") {
            head_count += 1;
            continue;
        }
        if req.status == 206 {
            ranged_get_count += 1;
        } else if req.status == 200 {
            full_get_count += 1;
        }
        if req.delivered_bytes > 0 {
            get_sizes.push(req.delivered_bytes);
        }

        let eff = effective_delivered_ranges(req);
        for r in &eff {
            delivered_items.push((req.seq, *r));
            // Detect speculative tail read: a single range reaching file end that starts before footer_offset.
            if req.status == 206
                && r.end >= file_map.file_size.saturating_sub(8)
                && r.start < file_map.footer_offset
            {
                let pre_footer = ByteRange::new(r.start, file_map.footer_offset.min(r.end));
                let (pre_hits, _) =
                    attribute_to_regions(&file_map.regions, &[(req.seq, pre_footer)]);
                for h in pre_hits {
                    if let Some(reg) = file_map.regions.get(h.region_index) {
                        if reg.kind.is_column_data() {
                            tail_overread_bytes =
                                tail_overread_bytes.saturating_add(h.bytes_downloaded);
                        }
                    }
                }
            }
        }
    }

    let overlap_summary = analyze_overlaps(&delivered_items);
    let (region_hits, oob_bytes) = attribute_to_regions(&file_map.regions, &delivered_items);

    let mut breakdown = RegionCategoryBreakdown {
        out_of_bounds_bytes: oob_bytes,
        ..Default::default()
    };

    let num_rgs = file_map.num_row_groups;
    let num_cols = file_map.num_columns;

    // Matrix[col][rg] -> (bytes_downloaded, unique_bytes, chunk_total_bytes)
    let mut col_rg_bytes = vec![vec![0_u64; num_rgs]; num_cols];
    let mut col_rg_unique = vec![vec![0_u64; num_rgs]; num_cols];
    let mut col_rg_size = vec![vec![0_u64; num_rgs]; num_cols];
    for chunk in &file_map.chunks {
        if chunk.column_index < num_cols && chunk.row_group < num_rgs {
            col_rg_size[chunk.column_index][chunk.row_group] = chunk.compressed_bytes;
        }
    }

    let total_pages = file_map
        .regions
        .iter()
        .filter(|r| r.kind == RegionKind::DataPage)
        .count();
    let mut pages_touched = 0usize;

    for hit in &region_hits {
        let Some(reg) = file_map.regions.get(hit.region_index) else {
            continue;
        };
        match reg.kind {
            RegionKind::MagicHeader => breakdown.header_bytes += hit.bytes_downloaded,
            RegionKind::DictionaryPage => breakdown.dictionary_bytes += hit.bytes_downloaded,
            RegionKind::DataPage => {
                breakdown.data_page_bytes += hit.bytes_downloaded;
                pages_touched += 1;
            }
            RegionKind::BloomFilter => breakdown.bloom_filter_bytes += hit.bytes_downloaded,
            RegionKind::ColumnIndex | RegionKind::OffsetIndex => {
                breakdown.page_index_bytes += hit.bytes_downloaded;
            }
            RegionKind::FooterMetadata | RegionKind::FooterLengthAndMagic => {
                breakdown.footer_bytes += hit.bytes_downloaded;
            }
            RegionKind::UnmappedPadding => breakdown.padding_bytes += hit.bytes_downloaded,
        }

        if reg.kind.is_column_data() {
            if let (Some(rg), Some(col)) = (reg.row_group, reg.column_index) {
                if col < num_cols && rg < num_rgs {
                    col_rg_bytes[col][rg] =
                        col_rg_bytes[col][rg].saturating_add(hit.bytes_downloaded);
                    col_rg_unique[col][rg] =
                        col_rg_unique[col][rg].saturating_add(hit.unique_bytes);
                }
            }
        }
    }

    let mut columns = Vec::with_capacity(num_cols);
    for col_info in &file_map.columns {
        let c = col_info.index;
        let bytes_downloaded: u64 = col_rg_bytes[c].iter().sum();
        let unique_bytes_downloaded: u64 = col_rg_unique[c].iter().sum();
        let overlap_bytes = bytes_downloaded.saturating_sub(unique_bytes_downloaded);
        let mut rg_touched = 0usize;
        let mut rg_cov = Vec::with_capacity(num_rgs);
        for rg in 0..num_rgs {
            let u = col_rg_unique[c][rg];
            if u > 0 {
                rg_touched += 1;
            }
            let denom = col_rg_size[c][rg];
            let p = if denom == 0 {
                if u > 0 {
                    100
                } else {
                    0
                }
            } else {
                ((u as f64 / denom as f64) * 100.0)
                    .round()
                    .clamp(0.0, 100.0) as u8
            };
            rg_cov.push(p);
        }
        columns.push(ColumnAccessSummary {
            column_index: c,
            column_name: col_info.name.clone(),
            total_compressed_bytes: col_info.total_compressed_bytes,
            bytes_downloaded,
            unique_bytes_downloaded,
            overlap_bytes,
            row_groups_touched: rg_touched,
            total_row_groups: num_rgs,
            coverage_pct: pct(unique_bytes_downloaded, col_info.total_compressed_bytes),
            row_group_coverage: rg_cov,
        });
    }

    let mut row_groups = Vec::with_capacity(num_rgs);
    let mut rgs_touched = 0usize;
    for rg_info in &file_map.row_groups {
        let rg = rg_info.index;
        let mut rg_bytes = 0_u64;
        let mut rg_unique = 0_u64;
        let mut cols_touched = 0usize;
        for c in 0..num_cols {
            rg_bytes = rg_bytes.saturating_add(col_rg_bytes[c][rg]);
            rg_unique = rg_unique.saturating_add(col_rg_unique[c][rg]);
            if col_rg_unique[c][rg] > 0 {
                cols_touched += 1;
            }
        }
        let touched = rg_unique > 0;
        if touched {
            rgs_touched += 1;
        }
        row_groups.push(RowGroupAccessSummary {
            row_group: rg,
            num_rows: rg_info.num_rows,
            total_compressed_bytes: rg_info.total_compressed_bytes,
            bytes_downloaded: rg_bytes,
            unique_bytes_downloaded: rg_unique,
            columns_touched: cols_touched,
            total_columns: num_cols,
            coverage_pct: pct(rg_unique, rg_info.total_compressed_bytes),
            touched,
        });
    }

    let row_group_pruning_pct = if num_rgs == 0 {
        0.0
    } else {
        pct((num_rgs.saturating_sub(rgs_touched)) as u64, num_rgs as u64)
    };
    let page_pruning_pct = if total_pages == 0 {
        0.0
    } else {
        pct(
            (total_pages.saturating_sub(pages_touched)) as u64,
            total_pages as u64,
        )
    };

    let coalescing_gap_bytes = compute_coalescing_gap_bytes(file_map, reqs, &col_rg_unique);
    let file_serial_waves = causal_serial_waves(&owned_reqs);

    FileTraceAnalysis {
        file_name: file_map.file_name.clone(),
        file_size: file_map.file_size,
        total_bytes_downloaded: overlap_summary.total_bytes,
        unique_bytes_downloaded: overlap_summary.unique_bytes,
        overlap_bytes: overlap_summary.overlap_bytes,
        overlap_pct: pct(overlap_summary.overlap_bytes, overlap_summary.total_bytes),
        file_coverage_pct: pct(overlap_summary.unique_bytes, file_map.file_size),
        duplicate_range_count: overlap_summary.duplicate_range_count,
        http_request_count: reqs.len(),
        head_request_count: head_count,
        ranged_get_count,
        full_get_count,
        aborted_request_count: aborted_count,
        unique_connections: connections.len(),
        max_concurrency: max_concurrency(&owned_reqs),
        serial_waves: file_serial_waves,
        row_groups_touched: rgs_touched,
        total_row_groups: num_rgs,
        row_group_pruning_pct,
        pages_touched,
        total_pages,
        page_pruning_pct,
        tail_overread_bytes,
        coalescing_gap_bytes,
        category_breakdown: breakdown,
        request_sizes: compute_size_stats(&mut get_sizes),
        columns,
        row_groups,
        overlapping_segments: overlap_summary.overlapping_segments,
    }
}

/// Computes exact bytes swept across inter-chunk physical gaps or provably
/// unprojected bystander columns inside coalesced `GET 206` requests.
///
/// Zero-false-positive guarantee:
/// 1. Any non-data gap region (`UnmappedPadding`, `BloomFilter`, `ColumnIndex`,
///    `OffsetIndex`) sandwiched strictly between two touched column-data regions
///    inside a single `GET 206` byte range is always counted.
/// 2. Any strictly interior column chunk inside a multi-column `GET 206` range
///    is counted ONLY if that column was skipped (`unique_bytes == 0`) in at
///    least one OTHER touched row group of the same trace (proving the column is
///    not part of the query's projected column set).
fn compute_coalescing_gap_bytes(
    file_map: &ParquetFileMap,
    reqs: &[&HttpRequestEvent],
    _col_rg_unique: &[Vec<u64>],
) -> u64 {
    // Track which (column, row_group) chunks were touched by *non-tail* data Range reads
    // so speculative footer tail overreads (e.g. Polars' 256 KiB tail read grazing RG N-1's
    // final column) never pollute the set of proven unprojected columns!
    let mut non_tail_col_rg = vec![vec![0_u64; file_map.num_row_groups]; file_map.num_columns];
    let mut non_tail_ranges: Vec<(u64, ByteRange)> = Vec::new();

    for req in reqs {
        if req.status != 206 || req.method.eq_ignore_ascii_case("HEAD") {
            continue;
        }
        for r in effective_delivered_ranges(req) {
            // Skip speculative tail reads touching the footer; accounted under tail_overread_bytes.
            if r.end >= file_map.file_size.saturating_sub(8) {
                continue;
            }
            non_tail_ranges.push((req.seq, r));
            let (hits, _) = attribute_to_regions(&file_map.regions, &[(req.seq, r)]);
            for h in hits {
                if let Some(reg) = file_map.regions.get(h.region_index) {
                    if reg.kind.is_column_data() {
                        if let (Some(c), Some(rg)) = (reg.column_index, reg.row_group) {
                            if c < file_map.num_columns && rg < file_map.num_row_groups {
                                non_tail_col_rg[c][rg] =
                                    non_tail_col_rg[c][rg].saturating_add(h.bytes_downloaded);
                            }
                        }
                    }
                }
            }
        }
    }

    let data_rgs: Vec<usize> = (0..file_map.num_row_groups)
        .filter(|&rg| (0..file_map.num_columns).any(|c| non_tail_col_rg[c][rg] > 0))
        .collect();
    let proven_unprojected_cols: BTreeSet<usize> = if data_rgs.len() >= 2 {
        (0..file_map.num_columns)
            .filter(|&c| data_rgs.iter().any(|&rg| non_tail_col_rg[c][rg] == 0))
            .collect()
    } else {
        BTreeSet::new()
    };

    let mut gap_bytes = 0_u64;
    for (seq, r) in non_tail_ranges {
        let (hits, _) = attribute_to_regions(&file_map.regions, &[(seq, r)]);
        let first_data = hits.iter().position(|h| {
            file_map
                .regions
                .get(h.region_index)
                .is_some_and(|reg| reg.kind.is_column_data())
        });
        let last_data = hits.iter().rposition(|h| {
            file_map
                .regions
                .get(h.region_index)
                .is_some_and(|reg| reg.kind.is_column_data())
        });
        let (Some(lo), Some(hi)) = (first_data, last_data) else {
            continue;
        };
        if hi <= lo + 1 {
            continue;
        }
        let lo_col = file_map
            .regions
            .get(hits[lo].region_index)
            .and_then(|reg| reg.column_index);
        let hi_col = file_map
            .regions
            .get(hits[hi].region_index)
            .and_then(|reg| reg.column_index);

        for h in &hits[(lo + 1)..hi] {
            let Some(reg) = file_map.regions.get(h.region_index) else {
                continue;
            };
            if !reg.kind.is_column_data() {
                gap_bytes = gap_bytes.saturating_add(h.bytes_downloaded);
            } else if let Some(col) = reg.column_index {
                // Never treat interior pages of the range's own start/end projected columns as gap waste!
                if Some(col) != lo_col
                    && Some(col) != hi_col
                    && proven_unprojected_cols.contains(&col)
                {
                    gap_bytes = gap_bytes.saturating_add(h.bytes_downloaded);
                }
            }
        }
    }
    gap_bytes
}

fn compute_size_stats(sizes: &mut [u64]) -> RequestSizeStats {
    if sizes.is_empty() {
        return RequestSizeStats::default();
    }
    sizes.sort_unstable();
    let n = sizes.len();
    let sum: u128 = sizes.iter().map(|&v| u128::from(v)).sum();
    let median = if n % 2 == 1 {
        sizes[n / 2]
    } else {
        (sizes[n / 2 - 1] + sizes[n / 2]) / 2
    };
    let p95_idx = ((n as f64 * 0.95).ceil() as usize)
        .saturating_sub(1)
        .min(n - 1);
    RequestSizeStats {
        min_bytes: sizes[0],
        median_bytes: median,
        p95_bytes: sizes[p95_idx],
        max_bytes: sizes[n - 1],
        mean_bytes: (sum as f64) / (n as f64),
    }
}

pub(crate) fn pct(num: u64, denom: u64) -> f64 {
    if denom == 0 {
        0.0
    } else {
        ((num as f64 / denom as f64) * 100.0 * 100.0).round() / 100.0
    }
}
