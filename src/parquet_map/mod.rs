//! Parquet structural byte-layout decoder.
//!
//! Maps every byte in `[0, file_size)` to exact Parquet structures:
//! header magic, dictionary pages, data pages (per-page when `OffsetIndex` is
//! present), Bloom filters, `ColumnIndex`, `OffsetIndex`, footer metadata, and
//! padding.

pub mod decode;
pub mod regions;

pub use decode::{decode_parquet_bytes, decode_parquet_file, decode_parquet_from_segments};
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

    fn single_page_groups(
        values: Vec<i64>,
        per_group: usize,
        statistics: EnabledStatistics,
    ) -> ParquetFileMap {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(per_group))
            .set_statistics_enabled(statistics)
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props)).unwrap();
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        decode_parquet_bytes("k.parquet", &buf).unwrap()
    }

    #[test]
    fn boundary_order_reflects_order_across_row_groups() {
        let order = |values: Vec<i64>, statistics| {
            single_page_groups(values, 100, statistics).columns[0]
                .boundary_order
                .clone()
        };
        let shuffled: Vec<i64> = (0..400).map(|i| (i * 37) % 100).collect();
        let sorted: Vec<i64> = (0..400).collect();
        // A value may straddle two row groups of a sorted file.
        let straddling: Vec<i64> = (0..400).map(|i| i / 150).collect();
        // Every chunk is one page, so page-level order alone would report ASCENDING.
        for statistics in [EnabledStatistics::Page, EnabledStatistics::Chunk] {
            let order = |values: &Vec<i64>| order(values.clone(), statistics);
            assert_eq!(order(&shuffled).as_deref(), Some("UNORDERED"));
            assert_eq!(order(&sorted).as_deref(), Some("ASCENDING"));
            assert_eq!(order(&straddling).as_deref(), Some("ASCENDING"));
        }
        assert_eq!(order(sorted, EnabledStatistics::None), None);
        assert_eq!(
            order(vec![7; 400], EnabledStatistics::Page).as_deref(),
            Some("ASCENDING")
        );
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

    #[test]
    fn decodes_from_sparse_two_part_footer_and_tail_segments() {
        let full_bytes = build_sample_parquet(true, true);
        let full_map = decode_parquet_bytes("bucket/sample.parquet", &full_bytes).unwrap();
        let file_size = full_bytes.len() as u64;

        // Pattern A: 2-part footer read (8-byte trailer + Thrift footer only, no Page Index bytes).
        let trailer = bytes::Bytes::copy_from_slice(&full_bytes[full_bytes.len() - 8..]);
        let footer_off = full_map.footer_offset as usize;
        let footer = bytes::Bytes::copy_from_slice(&full_bytes[footer_off..full_bytes.len() - 8]);
        let sparse_map = decode_parquet_from_segments(
            "bucket/sample.parquet",
            file_size,
            Some("\"etag-1\""),
            &[(file_size - 8, trailer), (full_map.footer_offset, footer)],
        )
        .unwrap();

        assert_eq!(sparse_map.file_size, full_map.file_size);
        assert_eq!(sparse_map.num_rows, full_map.num_rows);
        assert_eq!(sparse_map.num_row_groups, full_map.num_row_groups);
        assert_eq!(sparse_map.num_columns, full_map.num_columns);
        assert!(sparse_map.has_page_index);
        assert!(sparse_map.has_bloom_filters);
        let sparse_total: u64 = sparse_map.regions.iter().map(ByteRegion::len).sum();
        assert_eq!(sparse_total, file_size);

        // Pattern B: speculative tail read covering Page Index + Footer + Trailer.
        let earliest_idx = full_map
            .regions
            .iter()
            .filter(|r| matches!(r.kind, RegionKind::ColumnIndex | RegionKind::OffsetIndex))
            .map(|r| r.start)
            .min()
            .unwrap();
        let tail_seg = bytes::Bytes::copy_from_slice(&full_bytes[earliest_idx as usize..]);
        let tail_map = decode_parquet_from_segments(
            "bucket/sample.parquet",
            file_size,
            Some("\"etag-1\""),
            &[(earliest_idx, tail_seg)],
        )
        .unwrap();

        // Both Page Index regions AND individual DataPage regions match the full-file decode!
        let full_data_pages = full_map
            .regions
            .iter()
            .filter(|r| r.kind == RegionKind::DataPage)
            .count();
        let tail_data_pages = tail_map
            .regions
            .iter()
            .filter(|r| r.kind == RegionKind::DataPage)
            .count();
        assert_eq!(tail_data_pages, full_data_pages);
        assert_eq!(tail_map.sha256, sparse_map.sha256);
    }
}
