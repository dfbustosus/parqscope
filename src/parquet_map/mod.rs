//! Parquet structural byte-layout decoder.
//!
//! Maps every byte in `[0, file_size)` to exact Parquet structures:
//! header magic, dictionary pages, data pages (per-page when `OffsetIndex` is
//! present), Bloom filters, `ColumnIndex`, `OffsetIndex`, footer metadata, and
//! padding.

pub mod decode;
pub mod regions;

pub use decode::{decode_parquet_bytes, decode_parquet_file};
pub use regions::{
    ByteRegion, ColumnChunkSummary, ColumnInfo, ParquetFileMap, RegionKind, RowGroupInfo,
};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};

    use super::*;

    fn build_sample_parquet(with_page_index: bool, with_bloom: bool) -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let mut builder = WriterProperties::builder()
            .set_max_row_group_row_count(Some(100))
            .set_data_page_row_count_limit(50);
        builder = if with_page_index {
            builder
                .set_statistics_enabled(EnabledStatistics::Page)
                .set_offset_index_disabled(false)
        } else {
            builder
                .set_statistics_enabled(EnabledStatistics::Chunk)
                .set_offset_index_disabled(true)
        };
        if with_bloom {
            builder = builder.set_bloom_filter_enabled(true);
        }
        let props = builder.build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props)).unwrap();
        let ids: Vec<i64> = (0..250).collect();
        let regions: Vec<&str> = (0..250)
            .map(|i| match i % 3 {
                0 => "us-east",
                1 => "eu-west",
                _ => "ap-south",
            })
            .collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(regions)),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buf
    }

    #[test]
    fn decodes_exact_byte_partition_with_page_index_and_bloom() {
        let bytes = build_sample_parquet(true, true);
        let map = decode_parquet_bytes("sample.parquet", &bytes).unwrap();

        assert_eq!(map.file_size, bytes.len() as u64);
        assert_eq!(map.num_rows, 250);
        assert_eq!(map.num_columns, 2);
        assert_eq!(map.num_row_groups, 3);
        assert!(map.has_page_index);
        assert!(map.has_bloom_filters);

        // Verify exact contiguous non-overlapping partition of [0, file_size).
        let mut cursor = 0_u64;
        for region in &map.regions {
            assert_eq!(region.start, cursor, "gap or overlap at offset {cursor}");
            assert!(region.end > region.start);
            cursor = region.end;
        }
        assert_eq!(cursor, map.file_size);

        assert!(map
            .regions
            .iter()
            .any(|r| r.kind == RegionKind::MagicHeader));
        assert!(map.regions.iter().any(|r| r.kind == RegionKind::DataPage));
        assert!(map
            .regions
            .iter()
            .any(|r| r.kind == RegionKind::BloomFilter));
        assert!(map
            .regions
            .iter()
            .any(|r| r.kind == RegionKind::ColumnIndex));
        assert!(map
            .regions
            .iter()
            .any(|r| r.kind == RegionKind::OffsetIndex));
        assert!(map
            .regions
            .iter()
            .any(|r| r.kind == RegionKind::FooterMetadata));
        assert!(map
            .regions
            .iter()
            .any(|r| r.kind == RegionKind::FooterLengthAndMagic));
    }

    #[test]
    fn decodes_without_page_index_or_bloom() {
        let bytes = build_sample_parquet(false, false);
        let map = decode_parquet_bytes("plain.parquet", &bytes).unwrap();
        assert!(!map.has_page_index);
        assert!(!map.has_bloom_filters);
        let total: u64 = map.regions.iter().map(ByteRegion::len).sum();
        assert_eq!(total, map.file_size);
    }

    #[test]
    fn rejects_malformed_or_truncated_bytes_without_panicking() {
        assert!(decode_parquet_bytes("empty.parquet", &[]).is_err());
        assert!(decode_parquet_bytes("short.parquet", b"PAR1PAR1").is_err());
        assert!(decode_parquet_bytes("bad.parquet", b"NOPE12345678PAR1").is_err());
        assert!(decode_parquet_bytes("badlen.parquet", b"PAR1\xff\xff\xff\xffPAR1").is_err());
    }
}
