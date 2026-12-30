//! Apache Iceberg, Delta Lake, and multi-file Hive dataset HTTP I/O attribution.
//!
//! Classifies every recorded HTTP request by path/query convention into data
//! vs. lakehouse control-plane categories (Iceberg `metadata.json`, manifest
//! lists, manifest Avro files, positional/equality delete files; Delta
//! `_delta_log/*.json` commits and checkpoints; S3 `ListObjectsV2` listings)
//! and computes causal wave and byte overhead for table-level profiling.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::analyze::intervals::causal_serial_waves;
use crate::parquet_map::ParquetFileMap;
use crate::trace::events::HttpRequestEvent;

/// Detected lakehouse / multi-file table format for a trace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LakehouseFormat {
    /// Apache Iceberg table (`metadata/*.json`, Avro manifests, optional delete files).
    Iceberg,
    /// Delta Lake table (`_delta_log/*.json` and/or `*.checkpoint.parquet`).
    Delta,
    /// Multi-file Hive-partitioned or directory Parquet dataset.
    HivePartitioned,
    /// Plain Parquet dataset with S3 listing or auxiliary requests.
    ParquetDataset,
}

impl LakehouseFormat {
    /// Human-readable table format label.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Iceberg => "Apache Iceberg",
            Self::Delta => "Delta Lake",
            Self::HivePartitioned => "Hive-Partitioned Parquet",
            Self::ParquetDataset => "Parquet Dataset",
        }
    }
}

/// Fine-grained HTTP request category for lakehouse table profiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LakehouseRequestCategory {
    /// Iceberg table metadata JSON (`metadata/*.metadata.json`, `v*.json`, `version-hint.text`).
    IcebergMetadataJson,
    /// Iceberg snapshot manifest list Avro (`snap-*.avro`, `*manifest-list*.avro`).
    IcebergManifestList,
    /// Iceberg manifest Avro (`*-m*.avro`, `metadata/*.avro`).
    IcebergManifest,
    /// Iceberg Merge-on-Read positional or equality delete Parquet file.
    IcebergDeleteFile,
    /// Iceberg Puffin statistics sidecar (`*.puffin`).
    IcebergPuffin,
    /// Iceberg v3 deletion vector blob or sidecar (`*.puffin` DV / `*deletion-vector*`).
    IcebergDeletionVector,
    /// Delta Lake transaction log JSON (`_delta_log/*.json`, `_last_checkpoint`).
    DeltaLogJson,
    /// Delta Lake checkpoint Parquet/JSON (`_delta_log/*.checkpoint*.parquet`).
    DeltaCheckpoint,
    /// Parquet data file (`*.parquet` / `*.parq`).
    ParquetData,
    /// S3-compatible bucket/prefix listing (`list-type=2`).
    ListObjects,
    /// Other auxiliary HTTP request.
    Other,
}

impl LakehouseRequestCategory {
    /// Human-readable category name for terminal, SVG, and Web Studio output.
    pub const fn label(self) -> &'static str {
        match self {
            Self::IcebergMetadataJson => "Iceberg metadata.json",
            Self::IcebergManifestList => "Iceberg manifest list",
            Self::IcebergManifest => "Iceberg manifest",
            Self::IcebergDeleteFile => "Iceberg delete file",
            Self::IcebergPuffin => "Iceberg Puffin stats",
            Self::IcebergDeletionVector => "Iceberg deletion vector",
            Self::DeltaLogJson => "Delta _delta_log JSON",
            Self::DeltaCheckpoint => "Delta checkpoint",
            Self::ParquetData => "Parquet data",
            Self::ListObjects => "S3 ListObjects",
            Self::Other => "Other HTTP",
        }
    }

    /// True if this category represents table control-plane / metadata overhead.
    pub const fn is_metadata(self) -> bool {
        matches!(
            self,
            Self::IcebergMetadataJson
                | Self::IcebergManifestList
                | Self::IcebergManifest
                | Self::IcebergPuffin
                | Self::DeltaLogJson
                | Self::DeltaCheckpoint
                | Self::ListObjects
        )
    }
}

/// Aggregated HTTP I/O metrics for a single [`LakehouseRequestCategory`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LakehouseCategoryStats {
    /// Request category.
    pub category: LakehouseRequestCategory,
    /// Number of HTTP requests in this category.
    pub request_count: usize,
    /// Total delivered HTTP bytes in this category.
    pub bytes_downloaded: u64,
    /// Causal sequential HTTP round-trip waves attributable to this category.
    pub causal_waves: usize,
}

/// Table-level multi-file & lakehouse (Iceberg / Delta Lake) HTTP I/O summary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LakehouseSummary {
    /// Detected table format (`iceberg`, `delta`, `hive_partitioned`, or `parquet_dataset`).
    pub format: LakehouseFormat,
    /// Total Parquet data files known in the traced dataset.
    pub data_files_total: usize,
    /// Parquet data files actually touched by at least one HTTP request.
    pub data_files_touched: usize,
    /// Percentage of known data files completely pruned (`0..=100`).
    pub file_pruning_pct: f64,
    /// Total HTTP requests spent on table metadata / manifests / logs / listings.
    pub metadata_request_count: usize,
    /// Total HTTP bytes downloaded for table metadata / manifests / logs / listings.
    pub metadata_bytes_downloaded: u64,
    /// Causal sequential HTTP round-trip waves spent on metadata/control-plane traffic.
    pub metadata_waves: usize,
    /// Percentage of all HTTP requests spent on metadata/control-plane traffic.
    pub metadata_request_pct: f64,
    /// Percentage of all downloaded HTTP bytes spent on metadata/control-plane traffic.
    pub metadata_bytes_pct: f64,
    /// HTTP requests reading Iceberg Merge-on-Read delete files.
    pub delete_file_request_count: usize,
    /// HTTP bytes downloaded from Iceberg Merge-on-Read delete files.
    pub delete_file_bytes_downloaded: u64,
    /// Per-category breakdown ordered deterministically.
    pub categories: Vec<LakehouseCategoryStats>,
}

/// Classifies a single HTTP request path/query into a [`LakehouseRequestCategory`].
pub fn classify_request_path(path: &str) -> LakehouseRequestCategory {
    let lower = path.to_ascii_lowercase();
    if lower.contains("list-type=2") || lower.contains("list-type=1") {
        return LakehouseRequestCategory::ListObjects;
    }

    let (clean, query) = match lower.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (lower.as_str(), None),
    };
    if let Some(q) = query {
        let is_listing_query =
            q.contains("list-type=") || q.contains("prefix=") || q.contains("delimiter=");
        let looks_like_data_file = clean.ends_with(".parquet")
            || clean.ends_with(".parq")
            || clean.ends_with(".json")
            || clean.ends_with(".avro");
        if is_listing_query && !looks_like_data_file {
            return LakehouseRequestCategory::ListObjects;
        }
    }

    // Delta Lake transaction log and checkpoints.
    if clean.contains("_delta_log/") {
        if clean.contains(".checkpoint") {
            return LakehouseRequestCategory::DeltaCheckpoint;
        }
        if clean.ends_with(".json")
            || clean.ends_with("_last_checkpoint")
            || clean.ends_with(".crc")
        {
            return LakehouseRequestCategory::DeltaLogJson;
        }
    }

    // Iceberg v3 deletion vectors may live in dedicated sidecars or Puffin DV blobs.
    if clean.ends_with(".puffin") {
        let fname = clean.rsplit('/').next().unwrap_or(clean);
        if fname.contains("deletion-vector")
            || fname.contains("deletion_vector")
            || fname.contains("-dv-")
            || fname.contains("_dv.")
            || fname.contains("-dv.")
        {
            return LakehouseRequestCategory::IcebergDeletionVector;
        }
        return LakehouseRequestCategory::IcebergPuffin;
    }
    if clean.contains("deletion-vector")
        || clean.contains("deletion_vector")
        || clean.ends_with(".dv")
    {
        return LakehouseRequestCategory::IcebergDeletionVector;
    }

    // Apache Iceberg metadata JSON & version hint.
    if clean.ends_with(".metadata.json")
        || clean.ends_with("version-hint.text")
        || (clean.contains("metadata/") && clean.ends_with(".json"))
    {
        return LakehouseRequestCategory::IcebergMetadataJson;
    }

    // Apache Iceberg Avro manifest lists & manifests.
    if clean.ends_with(".avro") {
        let fname = clean.rsplit('/').next().unwrap_or(clean);
        if fname.starts_with("snap-") || fname.contains("manifest-list") {
            return LakehouseRequestCategory::IcebergManifestList;
        }
        return LakehouseRequestCategory::IcebergManifest;
    }

    // Iceberg Merge-on-Read delete files (positional or equality deletes).
    // Tightly scoped patterns avoid false positives on benign names like `user_deleted_events.parquet`.
    if clean.ends_with(".parquet") || clean.ends_with(".parq") {
        let fname = clean.rsplit('/').next().unwrap_or(clean);
        if clean.contains("/delete/")
            || clean.contains("/deletes/")
            || clean.starts_with("delete/")
            || clean.starts_with("deletes/")
            || fname.contains("-deletes.")
            || fname.contains("-pos-delete")
            || fname.contains("-eq-delete")
            || fname.contains("_pos_delete")
            || fname.contains("_eq_delete")
            || fname.contains("pos-deletes")
            || fname.contains("eq-deletes")
            || fname.contains("deletes-")
        {
            return LakehouseRequestCategory::IcebergDeleteFile;
        }
        return LakehouseRequestCategory::ParquetData;
    }

    LakehouseRequestCategory::Other
}

fn canonicalize_lakehouse_path(path: &str) -> String {
    let no_query = path.split('?').next().unwrap_or(path);
    no_query.trim_start_matches('/').to_string()
}

fn path_has_segment_suffix(full: &str, suffix: &str) -> bool {
    !suffix.is_empty()
        && full
            .strip_suffix(suffix)
            .is_some_and(|prefix| prefix.ends_with('/'))
}

/// Resolves a request path against known Parquet data files using:
/// 1. Exact canonical match (leading `/` and `?query` stripped),
/// 2. Path-segment suffix match (handling bucket prefixes such as
///    `my-bucket/data/a.parquet` <-> `data/a.parquet`),
/// 3. Unambiguous basename match (only when a single data file shares that basename).
fn match_known_data_file<'a>(req_path: &str, data_files: &[(&'a str, String)]) -> Option<&'a str> {
    let req_clean = canonicalize_lakehouse_path(req_path);
    if req_clean.is_empty() {
        return None;
    }

    // 1. Exact canonical match.
    if let Some((orig, _)) = data_files.iter().find(|(_, clean)| clean == &req_clean) {
        return Some(*orig);
    }

    // 2. Path-segment suffix match (prefer most specific / longest path match).
    let suffix_match = data_files
        .iter()
        .filter(|(_, clean)| {
            path_has_segment_suffix(&req_clean, clean) || path_has_segment_suffix(clean, &req_clean)
        })
        .max_by_key(|(_, clean)| clean.len())
        .map(|(orig, _)| *orig);
    if suffix_match.is_some() {
        return suffix_match;
    }

    // 3. Unique basename fallback.
    let req_base = req_clean.rsplit('/').next().unwrap_or(&req_clean);
    let mut base_matches = data_files.iter().filter_map(|(orig, clean)| {
        let base = clean.rsplit('/').next().unwrap_or(clean);
        (base == req_base).then_some(*orig)
    });
    let first = base_matches.next()?;
    if base_matches.next().is_none() {
        Some(first)
    } else {
        None
    }
}

/// Computes table-level multi-file & Iceberg/Delta HTTP I/O attribution.
///
/// Returns `None` for plain single-file Parquet traces with zero control-plane
/// requests so single-file `TraceReport` JSON stays minimal and backward-compatible.
pub fn analyze_lakehouse(
    files: &[ParquetFileMap],
    requests: &[HttpRequestEvent],
) -> Option<LakehouseSummary> {
    let mut grouped: BTreeMap<LakehouseRequestCategory, Vec<HttpRequestEvent>> = BTreeMap::new();
    for req in requests {
        let cat = classify_request_path(&req.path);
        grouped.entry(cat).or_default().push(req.clone());
    }

    let has_iceberg = grouped.contains_key(&LakehouseRequestCategory::IcebergMetadataJson)
        || grouped.contains_key(&LakehouseRequestCategory::IcebergManifestList)
        || grouped.contains_key(&LakehouseRequestCategory::IcebergManifest)
        || grouped.contains_key(&LakehouseRequestCategory::IcebergDeleteFile)
        || grouped.contains_key(&LakehouseRequestCategory::IcebergPuffin)
        || grouped.contains_key(&LakehouseRequestCategory::IcebergDeletionVector);
    let has_delta = grouped.contains_key(&LakehouseRequestCategory::DeltaLogJson)
        || grouped.contains_key(&LakehouseRequestCategory::DeltaCheckpoint);
    let has_listing = grouped.contains_key(&LakehouseRequestCategory::ListObjects);
    let is_multi_file = files.len() > 1;

    if !has_iceberg && !has_delta && !has_listing && !is_multi_file {
        return None;
    }

    let has_hive_partitions = files.iter().any(|f| f.file_name.contains('='));
    let format = if has_iceberg {
        LakehouseFormat::Iceberg
    } else if has_delta {
        LakehouseFormat::Delta
    } else if has_hive_partitions {
        LakehouseFormat::HivePartitioned
    } else {
        LakehouseFormat::ParquetDataset
    };

    // Separate Parquet data files from Delta checkpoints / Iceberg delete files when counting data files.
    let data_file_names: BTreeSet<&str> = files
        .iter()
        .map(|f| f.file_name.as_str())
        .filter(|name| classify_request_path(name) == LakehouseRequestCategory::ParquetData)
        .collect();
    let canonical_data_files: Vec<(&str, String)> = data_file_names
        .iter()
        .map(|&name| (name, canonicalize_lakehouse_path(name)))
        .collect();
    let touched_data_files: BTreeSet<&str> = requests
        .iter()
        .filter_map(|r| match_known_data_file(&r.path, &canonical_data_files))
        .collect();

    let data_files_total = data_file_names.len();
    let data_files_touched = touched_data_files.len();
    let file_pruning_pct = if data_files_total == 0 {
        0.0
    } else {
        ((data_files_total.saturating_sub(data_files_touched)) as f64 / data_files_total as f64)
            * 100.0
    };

    let mut categories = Vec::with_capacity(grouped.len());
    let mut metadata_events: Vec<HttpRequestEvent> = Vec::new();
    let mut metadata_bytes_downloaded = 0_u64;
    let mut delete_file_request_count = 0_usize;
    let mut delete_file_bytes_downloaded = 0_u64;

    for (cat, evs) in &grouped {
        let bytes: u64 = evs.iter().map(|e| e.delivered_bytes).sum();
        let waves = causal_serial_waves(evs);
        if cat.is_metadata() {
            metadata_bytes_downloaded = metadata_bytes_downloaded.saturating_add(bytes);
            metadata_events.extend(evs.iter().cloned());
        }
        if matches!(
            cat,
            LakehouseRequestCategory::IcebergDeleteFile
                | LakehouseRequestCategory::IcebergDeletionVector
        ) {
            delete_file_request_count += evs.len();
            delete_file_bytes_downloaded = delete_file_bytes_downloaded.saturating_add(bytes);
        }
        categories.push(LakehouseCategoryStats {
            category: *cat,
            request_count: evs.len(),
            bytes_downloaded: bytes,
            causal_waves: waves,
        });
    }

    let metadata_request_count = metadata_events.len();
    let metadata_waves = causal_serial_waves(&metadata_events);
    let total_reqs = requests.len();
    let total_bytes: u64 = requests.iter().map(|r| r.delivered_bytes).sum();

    let metadata_request_pct = if total_reqs == 0 {
        0.0
    } else {
        (metadata_request_count as f64 / total_reqs as f64) * 100.0
    };
    let metadata_bytes_pct = if total_bytes == 0 {
        0.0
    } else {
        (metadata_bytes_downloaded as f64 / total_bytes as f64) * 100.0
    };

    Some(LakehouseSummary {
        format,
        data_files_total,
        data_files_touched,
        file_pruning_pct,
        metadata_request_count,
        metadata_bytes_downloaded,
        metadata_waves,
        metadata_request_pct,
        metadata_bytes_pct,
        delete_file_request_count,
        delete_file_bytes_downloaded,
        categories,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_event(
        seq: u64,
        path: &str,
        bytes: u64,
        t_start_us: u64,
        duration_us: u64,
    ) -> HttpRequestEvent {
        HttpRequestEvent {
            seq,
            connection_id: 1,
            method: "GET".into(),
            path: path.into(),
            status: 200,
            range_header: None,
            ranges: Vec::new(),
            requested_bytes: bytes,
            delivered_bytes: bytes,
            aborted: false,
            t_start_us,
            ttfb_us: 10,
            duration_us,
            user_agent: None,
        }
    }

    #[test]
    fn classifies_iceberg_and_delta_paths_accurately() {
        assert_eq!(
            classify_request_path("warehouse/db/orders/metadata/v12.metadata.json"),
            LakehouseRequestCategory::IcebergMetadataJson
        );
        assert_eq!(
            classify_request_path("warehouse/db/orders/metadata/snap-123456-1-abc.avro"),
            LakehouseRequestCategory::IcebergManifestList
        );
        assert_eq!(
            classify_request_path("warehouse/db/orders/metadata/abc-m0.avro"),
            LakehouseRequestCategory::IcebergManifest
        );
        assert_eq!(
            classify_request_path("warehouse/db/orders/data/00001-pos-deletes.parquet"),
            LakehouseRequestCategory::IcebergDeleteFile
        );
        assert_eq!(
            classify_request_path("warehouse/db/orders/metadata/stats.puffin"),
            LakehouseRequestCategory::IcebergPuffin
        );
        assert_eq!(
            classify_request_path("warehouse/db/orders/data/00001-deletion-vector-1.puffin"),
            LakehouseRequestCategory::IcebergDeletionVector
        );
        assert_eq!(
            classify_request_path("warehouse/db/orders/data/dv-0001.dv"),
            LakehouseRequestCategory::IcebergDeletionVector
        );
        assert_eq!(
            classify_request_path("tables/events/_delta_log/00000000000000000005.json"),
            LakehouseRequestCategory::DeltaLogJson
        );
        assert_eq!(
            classify_request_path(
                "tables/events/_delta_log/00000000000000000010.checkpoint.parquet"
            ),
            LakehouseRequestCategory::DeltaCheckpoint
        );
        assert_eq!(
            classify_request_path("tables/events/part-0000.parquet"),
            LakehouseRequestCategory::ParquetData
        );
        assert_eq!(
            classify_request_path("/?list-type=2&prefix=tables/"),
            LakehouseRequestCategory::ListObjects
        );
    }

    #[test]
    fn aggregates_iceberg_metadata_waves_and_delete_files() {
        let events = vec![
            mk_event(1, "metadata/v4.metadata.json", 4_096, 0, 500),
            mk_event(2, "metadata/snap-99-1-aa.avro", 8_192, 600, 500),
            mk_event(3, "metadata/aa-m0.avro", 12_288, 1_200, 500),
            mk_event(4, "data/0001-pos-deletes.parquet", 32_768, 1_800, 500),
            mk_event(5, "data/part-0000.parquet", 65_536, 1_850, 500),
        ];

        let summary = analyze_lakehouse(&[], &events).unwrap();
        assert_eq!(summary.format, LakehouseFormat::Iceberg);
        assert_eq!(summary.metadata_request_count, 3);
        assert_eq!(summary.metadata_waves, 3);
        assert_eq!(summary.metadata_bytes_downloaded, 4_096 + 8_192 + 12_288);
        assert_eq!(summary.delete_file_request_count, 1);
        assert_eq!(summary.delete_file_bytes_downloaded, 32_768);
        assert!((summary.metadata_request_pct - 60.0).abs() < 0.01);
    }

    #[test]
    fn delete_file_heuristic_avoids_benign_names_and_catches_iceberg_patterns() {
        // Benign table/file names containing "delete" must remain ParquetData.
        for benign in [
            "data/user_deleted_events.parquet",
            "warehouse/soft_delete_audit.parquet",
            "tables/account_deletions_2025.parquet",
        ] {
            assert_eq!(
                classify_request_path(benign),
                LakehouseRequestCategory::ParquetData,
                "benign path `{benign}` must not be misclassified as Iceberg delete file"
            );
        }

        // Real Iceberg Merge-on-Read positional & equality delete naming conventions.
        for delete_path in [
            "warehouse/db/orders/delete/00001.parquet",
            "warehouse/db/orders/deletes/00002.parquet",
            "data/00001-deletes.parquet",
            "data/00001-pos-delete-0.parquet",
            "data/00001-eq-delete-0.parquet",
            "data/00001_pos_delete.parquet",
            "data/00001_eq_delete.parquet",
            "data/pos-deletes-0001.parquet",
            "data/eq-deletes-0001.parquet",
            "data/deletes-0001.parquet",
        ] {
            assert_eq!(
                classify_request_path(delete_path),
                LakehouseRequestCategory::IcebergDeleteFile,
                "delete path `{delete_path}` must classify as IcebergDeleteFile"
            );
        }

        // S3 ListObjects v1 (`prefix=` / `delimiter=`) on bucket path classifies as ListObjects.
        assert_eq!(
            classify_request_path("my-bucket?prefix=tables/&delimiter=/"),
            LakehouseRequestCategory::ListObjects
        );
    }

    fn mk_dummy_file_map(file_name: &str) -> ParquetFileMap {
        ParquetFileMap {
            file_name: file_name.into(),
            file_size: 1_024,
            sha256: "0".repeat(64),
            num_rows: 100,
            num_row_groups: 1,
            num_columns: 1,
            created_by: None,
            format_version: 2,
            footer_offset: 900,
            footer_len: 116,
            has_page_index: false,
            has_bloom_filters: false,
            columns: Vec::new(),
            row_groups: Vec::new(),
            chunks: Vec::new(),
            regions: Vec::new(),
        }
    }

    #[test]
    fn canonicalizes_data_files_touched_across_bucket_prefixes_and_queries() {
        let files = vec![
            mk_dummy_file_map("data/a.parquet"),
            mk_dummy_file_map("data/b.parquet"),
            mk_dummy_file_map("year=2025/month=01/part-0.parquet"),
            mk_dummy_file_map("year=2025/month=02/part-0.parquet"),
        ];
        let events = vec![
            // Bucket-prefixed proxy path + query string matching `data/a.parquet`.
            mk_event(1, "my-bucket/data/a.parquet?versionId=v1", 512, 0, 100),
            // Exact path with leading slash for the same file (must not double-count!).
            mk_event(2, "/data/a.parquet", 256, 120, 100),
            // Bucket-prefixed Hive partition path matching ONLY month=01 (not month=02).
            mk_event(
                3,
                "my-bucket/year=2025/month=01/part-0.parquet",
                512,
                250,
                100,
            ),
        ];

        let summary = analyze_lakehouse(&files, &events).unwrap();
        assert_eq!(summary.format, LakehouseFormat::HivePartitioned);
        assert_eq!(summary.data_files_total, 4);
        assert_eq!(summary.data_files_touched, 2);
        assert!((summary.file_pruning_pct - 50.0).abs() < 0.01);
    }
}
