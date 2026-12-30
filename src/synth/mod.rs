//! Deterministic synthetic Parquet dataset generator for benchmarks and demos.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};

use crate::error::{Error, Result};

/// Built-in canonical Parquet file organization layouts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SynthLayout {
    /// Rows strictly sorted by `event_date` (optimal row-group & page pruning).
    Sorted,
    /// Rows uniformly shuffled across all row groups (worst-case pruning).
    Shuffled,
    /// Rows clustered by `(region, event_date)`.
    Clustered,
    /// Sorted by `event_date` but written without ColumnIndex / OffsetIndex.
    NoPageIndex,
    /// Shuffled with Split-Block Bloom Filters enabled on high-cardinality `order_id`.
    WithBloom,
    /// Wide 64-column analytical table (tests column projection & coalescing gaps).
    Wide,
}

impl SynthLayout {
    /// Parses a layout name from CLI input.
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "sorted" => Ok(Self::Sorted),
            "shuffled" => Ok(Self::Shuffled),
            "clustered" => Ok(Self::Clustered),
            "no-page-index" | "no_page_index" => Ok(Self::NoPageIndex),
            "with-bloom" | "with_bloom" | "bloom" => Ok(Self::WithBloom),
            "wide" => Ok(Self::Wide),
            other => Err(Error::Config(format!(
                "unknown synth layout `{other}` (expected: sorted, shuffled, clustered, no-page-index, with-bloom, wide)"
            ))),
        }
    }

    /// Canonical CLI slug for this layout.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sorted => "sorted",
            Self::Shuffled => "shuffled",
            Self::Clustered => "clustered",
            Self::NoPageIndex => "no-page-index",
            Self::WithBloom => "with-bloom",
            Self::Wide => "wide",
        }
    }
}

/// Configuration for generating a synthetic Parquet benchmark file.
#[derive(Debug, Clone)]
pub struct SynthConfig {
    /// Total rows to write.
    pub rows: usize,
    /// Target rows per Parquet row group.
    pub row_group_rows: usize,
    /// Physical layout / organization preset.
    pub layout: SynthLayout,
    /// Compression codec name (`snappy`, `lz4`, `gzip`, `brotli`, `zstd`, `uncompressed`).
    pub compression: String,
    /// Deterministic PRNG seed.
    pub seed: u64,
}

impl Default for SynthConfig {
    fn default() -> Self {
        Self {
            rows: 1_048_576,
            row_group_rows: 32_768,
            layout: SynthLayout::Sorted,
            compression: "snappy".into(),
            seed: 42,
        }
    }
}

/// Default selective SQL query matching the generated synthetic schema.
pub const DEFAULT_DEMO_QUERY: &str =
    "SELECT COUNT(*) AS cnt, SUM(amount) AS total_amount FROM data WHERE event_date = 20250115";

/// Generates a deterministic Parquet file at `out_path` according to `cfg`.
pub fn generate_parquet(out_path: &Path, cfg: &SynthConfig) -> Result<()> {
    let compression = parse_compression(&cfg.compression)?;
    let rg_rows = cfg.row_group_rows.max(1);
    let page_rows = (rg_rows / 4).max(256);

    let mut props = WriterProperties::builder()
        .set_compression(compression)
        .set_max_row_group_row_count(Some(rg_rows))
        .set_data_page_row_count_limit(page_rows);

    match cfg.layout {
        SynthLayout::NoPageIndex => {
            props = props
                .set_statistics_enabled(EnabledStatistics::Chunk)
                .set_offset_index_disabled(true);
        }
        SynthLayout::WithBloom => {
            props = props
                .set_statistics_enabled(EnabledStatistics::Page)
                .set_offset_index_disabled(false)
                .set_bloom_filter_enabled(true);
        }
        _ => {
            props = props
                .set_statistics_enabled(EnabledStatistics::Page)
                .set_offset_index_disabled(false);
        }
    }

    let extra_wide_cols = if cfg.layout == SynthLayout::Wide {
        58
    } else {
        0
    };

    let mut fields = vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("event_date", DataType::Int32, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("amount", DataType::Float64, false),
        Field::new("payload", DataType::Utf8, false),
    ];
    for idx in 0..extra_wide_cols {
        fields.push(Field::new(
            format!("metric_{idx:02}"),
            DataType::Int64,
            false,
        ));
    }
    let schema = Arc::new(Schema::new(fields));

    // Build logical row indices in the requested physical ordering.
    let n = cfg.rows;
    let mut row_order: Vec<usize> = (0..n).collect();
    let mut rng = SplitMix64::new(cfg.seed);

    match cfg.layout {
        SynthLayout::Sorted | SynthLayout::NoPageIndex | SynthLayout::Wide => {
            // Already sorted by event_date (which increases monotonically with logical index).
        }
        SynthLayout::Shuffled | SynthLayout::WithBloom => {
            // Deterministic Fisher-Yates shuffle.
            for i in (1..n).rev() {
                let j = (rng.next_u64() as usize) % (i + 1);
                row_order.swap(i, j);
            }
        }
        SynthLayout::Clustered => {
            row_order.sort_by_key(|&i| (i % 4, i));
        }
    }

    if let Some(parent) = out_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let file = File::create(out_path)?;
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props.build()))?;

    let regions = ["us-east", "us-west", "eu-west", "ap-south"];
    let categories = [
        "compute",
        "storage",
        "network",
        "analytics",
        "ml",
        "security",
    ];

    for chunk in row_order.chunks(rg_rows) {
        let len = chunk.len();
        let mut order_ids = Vec::with_capacity(len);
        let mut event_dates = Vec::with_capacity(len);
        let mut region_vals = Vec::with_capacity(len);
        let mut cat_vals = Vec::with_capacity(len);
        let mut amounts = Vec::with_capacity(len);
        let mut payloads = Vec::with_capacity(len);

        for &logical_idx in chunk {
            // 96 days (= 32 * 3) aligns each calendar day cleanly inside a single
            // row group for standard power-of-two RG counts (4, 8, 16, 32).
            let day_offset = if n == 0 {
                0
            } else {
                ((logical_idx * 96) / n.max(1)) as i32
            };
            let month = 1 + (day_offset / 30);
            let day = 1 + (day_offset % 30);
            let yyyymmdd = 20250000 + month * 100 + day;
            let mut row_rng = SplitMix64::new(
                cfg.seed ^ (logical_idx as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
            );
            let oid = (logical_idx as i64) * 13 + 100_000;
            let reg = regions[logical_idx % regions.len()];
            let cat = categories[(row_rng.next_u64() as usize) % categories.len()];
            let amt = ((row_rng.next_u64() % 100_000) as f64) / 100.0;
            let tag_hex = row_rng.next_u64();

            order_ids.push(oid);
            event_dates.push(yyyymmdd);
            region_vals.push(reg);
            cat_vals.push(cat);
            amounts.push(amt);
            payloads.push(format!("evt-{reg}-{cat}-{tag_hex:016x}"));
        }

        let mut cols: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(order_ids)),
            Arc::new(Int32Array::from(event_dates)),
            Arc::new(StringArray::from(region_vals)),
            Arc::new(StringArray::from(cat_vals)),
            Arc::new(Float64Array::from(amounts)),
            Arc::new(StringArray::from(payloads)),
        ];

        for extra_idx in 0..extra_wide_cols {
            let vals: Vec<i64> = chunk
                .iter()
                .map(|&li| ((li as i64).wrapping_mul(31 + extra_idx as i64)) % 10_000)
                .collect();
            cols.push(Arc::new(Int64Array::from(vals)));
        }

        let batch = RecordBatch::try_new(Arc::clone(&schema), cols)?;
        writer.write(&batch)?;
        writer.flush()?;
    }

    writer.close()?;
    Ok(())
}

fn parse_compression(name: &str) -> Result<Compression> {
    match name.trim().to_ascii_lowercase().as_str() {
        "snappy" => Ok(Compression::SNAPPY),
        "lz4" | "lz4_raw" => Ok(Compression::LZ4_RAW),
        "gzip" => Ok(Compression::GZIP(Default::default())),
        "brotli" => Ok(Compression::BROTLI(Default::default())),
        "zstd" | "zst" => Ok(Compression::ZSTD(Default::default())),
        "uncompressed" | "none" => Ok(Compression::UNCOMPRESSED),
        other => Err(Error::Config(format!(
            "unsupported compression `{other}` (expected: snappy, lz4, gzip, brotli, zstd, uncompressed)"
        ))),
    }
}

/// Fast, deterministic SplitMix64 PRNG (zero dependencies, cross-platform identical).
struct SplitMix64(u64);

impl SplitMix64 {
    const fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_map::decode_parquet_file;

    #[test]
    fn generates_sorted_and_shuffled_files_with_expected_pruning_stats() {
        let dir = tempfile::tempdir().unwrap();
        let sorted_path = dir.path().join("sorted.parquet");
        let shuffled_path = dir.path().join("shuffled.parquet");

        generate_parquet(
            &sorted_path,
            &SynthConfig {
                rows: 4000,
                row_group_rows: 500,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();

        generate_parquet(
            &shuffled_path,
            &SynthConfig {
                rows: 4000,
                row_group_rows: 500,
                layout: SynthLayout::Shuffled,
                ..Default::default()
            },
        )
        .unwrap();

        let s_map = decode_parquet_file(&sorted_path).unwrap();
        let u_map = decode_parquet_file(&shuffled_path).unwrap();
        assert_eq!(s_map.num_rows, 4000);
        assert_eq!(u_map.num_rows, 4000);
        assert_eq!(s_map.num_row_groups, 8);
        assert_eq!(u_map.num_row_groups, 8);
        assert!(s_map.has_page_index);

        // In sorted file, event_date min/max intervals across row groups are narrow.
        let rg0 = s_map
            .chunks
            .iter()
            .find(|c| c.row_group == 0 && c.column_name == "event_date")
            .unwrap();
        let rg7 = s_map
            .chunks
            .iter()
            .find(|c| c.row_group == 7 && c.column_name == "event_date")
            .unwrap();
        assert_ne!(rg0.max_value, rg7.max_value);
    }
}
