//! Parquet metadata decoder that maps every byte offset `[0, file_size)` to a
//! typed structural [`ByteRegion`].

use std::fs::File;
use std::io::{BufReader, Cursor, Read, Seek, SeekFrom};
use std::path::Path;

use bytes::{Bytes, BytesMut};
use parquet::basic::SortOrder;
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::parquet_map::regions::{
    ByteRegion, ColumnChunkSummary, ColumnInfo, ParquetFileMap, RegionKind, RowGroupInfo,
};

const PARQUET_MAGIC: &[u8; 4] = b"PAR1";
const MIN_PARQUET_FILE_SIZE: u64 = 12;

/// Decodes the full structural byte-offset map of a Parquet file on disk.
///
/// Streams the SHA-256 digest in 64 KiB chunks and parses only footer + page
/// index metadata without loading row data into memory.
pub fn decode_parquet_file(path: &Path) -> Result<ParquetFileMap> {
    if !path.is_file() {
        return Err(Error::InvalidPath(path.to_path_buf()));
    }

    let file_name = path
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| path.display().to_string());

    let mut file = File::open(path)?;
    let file_size = file.metadata()?.len();
    let footer_len = read_and_validate_magic_and_footer_len(&mut file, file_size)?;

    file.seek(SeekFrom::Start(0))?;
    let sha256 = sha256_reader(&mut file)?;

    file.seek(SeekFrom::Start(0))?;
    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .parse_and_finish(&file)?;

    build_file_map(&file_name, file_size, sha256, footer_len, &metadata)
}

/// Decodes the full structural byte-offset map from an in-memory Parquet buffer.
pub fn decode_parquet_bytes(file_name: &str, data: &[u8]) -> Result<ParquetFileMap> {
    let file_size = data.len() as u64;
    if file_size < MIN_PARQUET_FILE_SIZE {
        return Err(Error::Parquet(parquet::errors::ParquetError::General(
            format!("Parquet buffer too small ({file_size} bytes, minimum 12)"),
        )));
    }
    if &data[0..4] != PARQUET_MAGIC || &data[data.len() - 4..] != PARQUET_MAGIC {
        return Err(Error::Parquet(parquet::errors::ParquetError::General(
            "invalid Parquet magic bytes (expected PAR1)".into(),
        )));
    }
    let len_slice = &data[data.len() - 8..data.len() - 4];
    let footer_len =
        u32::from_le_bytes([len_slice[0], len_slice[1], len_slice[2], len_slice[3]]) as u64;
    if footer_len + 8 > file_size.saturating_sub(4) {
        return Err(Error::Parquet(parquet::errors::ParquetError::General(
            format!("invalid Parquet footer length {footer_len} for file size {file_size}"),
        )));
    }

    let mut hasher = Sha256::new();
    hasher.update(data);
    let sha256 = hex::encode(hasher.finalize());

    let bytes = Bytes::copy_from_slice(data);
    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .parse_and_finish(&bytes)?;

    build_file_map(file_name, file_size, sha256, footer_len, &metadata)
}

/// Decodes a complete `[0, file_size)` [`ParquetFileMap`] purely from passively
/// intercepted tail byte segments (e.g. HTTP `206 Partial Content` responses
/// captured by `parqscope proxy`) without touching local disk or issuing extra
/// upstream requests.
///
/// Supports both single-request speculative tail reads (Polars / DataFusion)
/// and multi-request footer + page-index reads (DuckDB / PyArrow). When page
/// index bytes were also captured in `segments`, per-page `OffsetIndex` and
/// `ColumnIndex` metadata are decoded automatically; otherwise decoding falls
/// back cleanly to row-group / column-chunk footer metadata.
pub fn decode_parquet_from_segments(
    file_name: &str,
    file_size: u64,
    identity_tag: Option<&str>,
    segments: &[(u64, Bytes)],
) -> Result<ParquetFileMap> {
    if file_size < MIN_PARQUET_FILE_SIZE {
        return Err(Error::Parquet(ParquetError::General(format!(
            "Parquet object too small ({file_size} bytes, minimum 12)"
        ))));
    }

    let reader = SparseChunkReader::new(file_size, segments);
    let tail = reader.get_bytes(file_size - 8, 8)?;
    if &tail[4..8] != PARQUET_MAGIC {
        return Err(Error::Parquet(ParquetError::General(
            "missing trailing PAR1 magic bytes in captured tail".into(),
        )));
    }
    let footer_len = u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]) as u64;
    if footer_len + 8 > file_size.saturating_sub(4) {
        return Err(Error::Parquet(ParquetError::General(format!(
            "invalid Parquet footer length {footer_len} for object size {file_size}"
        ))));
    }

    let footer_offset = file_size.saturating_sub(8 + footer_len);
    let footer_slice_len = usize::try_from(footer_len + 8).map_err(|_| {
        Error::Parquet(ParquetError::General(format!(
            "Parquet footer length {footer_len} exceeds addressable memory"
        )))
    })?;
    let footer_and_trailer = reader.get_bytes(footer_offset, footer_slice_len)?;

    let metadata = match ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .parse_and_finish(&reader)
    {
        Ok(m) => m,
        Err(_) => ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Skip)
            .parse_and_finish(&reader)?,
    };

    // Deterministic SHA-256 fingerprint derived from object size, ETag (when
    // present), and the verified Thrift footer bytes.
    let mut hasher = Sha256::new();
    hasher.update(file_size.to_le_bytes());
    if let Some(tag) = identity_tag {
        hasher.update(tag.as_bytes());
    }
    hasher.update(&footer_and_trailer);
    let sha256 = hex::encode(hasher.finalize());

    build_file_map(file_name, file_size, sha256, footer_len, &metadata)
}

/// Read-only sparse [`ChunkReader`] backed by sorted, coalesced captured byte
/// segments from HTTP `206` / `200` responses.
struct SparseChunkReader {
    file_size: u64,
    /// Sorted by `start`, non-empty, coalesced where overlapping/adjacent.
    segments: Vec<(u64, Bytes)>,
}

impl SparseChunkReader {
    fn new(file_size: u64, raw_segments: &[(u64, Bytes)]) -> Self {
        let mut sorted: Vec<(u64, Bytes)> = raw_segments
            .iter()
            .filter(|(start, b)| !b.is_empty() && *start < file_size)
            .map(|(start, b)| {
                let max_len = (file_size - *start).min(b.len() as u64) as usize;
                (*start, b.slice(0..max_len))
            })
            .collect();
        sorted.sort_by_key(|(start, b)| (*start, std::cmp::Reverse(b.len())));

        let mut merged: Vec<(u64, Bytes)> = Vec::with_capacity(sorted.len());
        for (start, data) in sorted {
            let end = start.saturating_add(data.len() as u64);
            if let Some((prev_start, prev_data)) = merged.last_mut() {
                let prev_end = prev_start.saturating_add(prev_data.len() as u64);
                if end <= prev_end {
                    continue;
                }
                if start <= prev_end {
                    let skip = (prev_end - start) as usize;
                    let mut combined = BytesMut::with_capacity(prev_data.len() + data.len() - skip);
                    combined.extend_from_slice(prev_data);
                    combined.extend_from_slice(&data[skip..]);
                    *prev_data = combined.freeze();
                    continue;
                }
            }
            merged.push((start, data));
        }

        Self {
            file_size,
            segments: merged,
        }
    }
}

impl Length for SparseChunkReader {
    fn len(&self) -> u64 {
        self.file_size
    }
}

impl ChunkReader for SparseChunkReader {
    type T = Cursor<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let idx = self
            .segments
            .partition_point(|(s, d)| s.saturating_add(d.len() as u64) <= start);
        let Some((seg_start, seg_bytes)) = self.segments.get(idx) else {
            return Err(ParquetError::EOF(format!(
                "byte offset {start} not present in captured proxy segments"
            )));
        };
        if start < *seg_start {
            return Err(ParquetError::EOF(format!(
                "byte offset {start} falls in uncaptured gap before {seg_start}"
            )));
        }
        let rel = (start - *seg_start) as usize;
        Ok(Cursor::new(seg_bytes.slice(rel..)))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let end = start
            .checked_add(length as u64)
            .ok_or_else(|| ParquetError::EOF("byte range overflow".into()))?;
        if end > self.file_size {
            return Err(ParquetError::EOF(format!(
                "requested [{start}, {end}) exceeds file size {}",
                self.file_size
            )));
        }
        let idx = self
            .segments
            .partition_point(|(s, d)| s.saturating_add(d.len() as u64) <= start);
        let Some((seg_start, seg_bytes)) = self.segments.get(idx) else {
            return Err(ParquetError::EOF(format!(
                "range [{start}, {end}) not present in captured proxy segments"
            )));
        };
        let seg_end = seg_start.saturating_add(seg_bytes.len() as u64);
        if start < *seg_start || end > seg_end {
            return Err(ParquetError::EOF(format!(
                "range [{start}, {end}) only partially captured (segment [{seg_start}, {seg_end}))"
            )));
        }
        let rel_start = (start - *seg_start) as usize;
        Ok(seg_bytes.slice(rel_start..rel_start + length))
    }
}

fn read_and_validate_magic_and_footer_len(file: &mut File, file_size: u64) -> Result<u64> {
    if file_size < MIN_PARQUET_FILE_SIZE {
        return Err(Error::Parquet(parquet::errors::ParquetError::General(
            format!("Parquet file too small ({file_size} bytes, minimum 12)"),
        )));
    }
    let mut header = [0_u8; 4];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut header)?;
    if &header != PARQUET_MAGIC {
        return Err(Error::Parquet(parquet::errors::ParquetError::General(
            "missing leading PAR1 magic bytes".into(),
        )));
    }
    let mut tail = [0_u8; 8];
    file.seek(SeekFrom::Start(file_size - 8))?;
    file.read_exact(&mut tail)?;
    if &tail[4..8] != PARQUET_MAGIC {
        return Err(Error::Parquet(parquet::errors::ParquetError::General(
            "missing trailing PAR1 magic bytes".into(),
        )));
    }
    let footer_len = u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]) as u64;
    if footer_len + 8 > file_size.saturating_sub(4) {
        return Err(Error::Parquet(parquet::errors::ParquetError::General(
            format!("invalid footer length {footer_len} for {file_size}-byte file"),
        )));
    }
    Ok(footer_len)
}

fn sha256_reader(file: &mut File) -> Result<String> {
    let mut reader = BufReader::new(file);
    let mut hasher = Sha256::new();
    let mut buf = [0_u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn build_file_map(
    file_name: &str,
    file_size: u64,
    sha256: String,
    footer_len: u64,
    metadata: &ParquetMetaData,
) -> Result<ParquetFileMap> {
    let file_meta = metadata.file_metadata();
    let schema = file_meta.schema_descr();
    let num_columns = schema.num_columns();
    let num_row_groups = metadata.num_row_groups();
    let num_rows = u64::try_from(file_meta.num_rows()).unwrap_or(0);
    let footer_offset = file_size.saturating_sub(8 + footer_len);

    let mut columns: Vec<ColumnInfo> = (0..num_columns)
        .map(|idx| {
            let col = schema.column(idx);
            ColumnInfo {
                index: idx,
                name: col.path().string(),
                physical_type: format!("{:?}", col.physical_type()),
                logical_type: col.logical_type_ref().map(|lt| format!("{lt:?}")),
                total_compressed_bytes: 0,
                total_uncompressed_bytes: 0,
                has_bloom_filter: false,
                has_page_index: false,
                boundary_order: None,
            }
        })
        .collect();

    let mut raw_regions: Vec<ByteRegion> = Vec::with_capacity(num_row_groups * num_columns * 2 + 4);
    raw_regions.push(make_simple_region(0, 4, RegionKind::MagicHeader));

    let mut row_groups = Vec::with_capacity(num_row_groups);
    let mut chunks = Vec::with_capacity(num_row_groups * num_columns);
    let mut file_has_page_index = false;
    let mut file_has_bloom_filters = false;

    for (rg_idx, rg) in metadata.row_groups().iter().enumerate() {
        let rg_page_index = metadata.page_index_for_row_group(rg_idx);
        let mut rg_start = u64::MAX;
        let mut rg_end = 0_u64;
        let mut rg_compressed = 0_u64;
        let mut rg_uncompressed = 0_u64;

        for (col_idx, chunk) in rg.columns().iter().enumerate() {
            let col_name = columns
                .get(col_idx)
                .map(|c| c.name.clone())
                .unwrap_or_else(|| format!("col_{col_idx}"));
            let compression = format!("{:?}", chunk.compression());
            let (chunk_start, chunk_len) = chunk.byte_range();
            let chunk_end = chunk_start.saturating_add(chunk_len).min(file_size);
            let compressed_bytes = u64::try_from(chunk.compressed_size()).unwrap_or(chunk_len);
            let uncompressed_bytes = u64::try_from(chunk.uncompressed_size()).unwrap_or(0);
            let num_values = u64::try_from(chunk.num_values()).unwrap_or(0);

            rg_start = rg_start.min(chunk_start);
            rg_end = rg_end.max(chunk_end);
            rg_compressed = rg_compressed.saturating_add(compressed_bytes);
            rg_uncompressed = rg_uncompressed.saturating_add(uncompressed_bytes);

            let has_bloom = chunk
                .bloom_filter_offset()
                .zip(chunk.bloom_filter_length())
                .is_some_and(|(o, l)| o >= 0 && l > 0);
            let has_col_idx = chunk
                .column_index_offset()
                .zip(chunk.column_index_length())
                .is_some_and(|(o, l)| o >= 0 && l > 0);
            let has_off_idx = chunk
                .offset_index_offset()
                .zip(chunk.offset_index_length())
                .is_some_and(|(o, l)| o >= 0 && l > 0);
            let has_page_idx = has_col_idx || has_off_idx;

            if has_bloom {
                file_has_bloom_filters = true;
            }
            if has_page_idx {
                file_has_page_index = true;
            }
            let chunk_col_index = rg_page_index.column_index(col_idx);
            let boundary_order = extract_boundary_order(chunk_col_index);

            if let Some(col_info) = columns.get_mut(col_idx) {
                col_info.total_compressed_bytes = col_info
                    .total_compressed_bytes
                    .saturating_add(compressed_bytes);
                col_info.total_uncompressed_bytes = col_info
                    .total_uncompressed_bytes
                    .saturating_add(uncompressed_bytes);
                col_info.has_bloom_filter |= has_bloom;
                col_info.has_page_index |= has_page_idx;
                if let Some(ref bo) = boundary_order {
                    col_info.boundary_order = Some(match col_info.boundary_order.as_deref() {
                        None => bo.clone(),
                        Some(prev) if prev == bo => bo.clone(),
                        Some(_) => "UNORDERED".to_string(),
                    });
                }
            }

            let (min_value, max_value, null_count) = extract_chunk_stats(chunk);
            let data_page_offset = u64::try_from(chunk.data_page_offset()).unwrap_or(chunk_start);
            let dict_offset = chunk
                .dictionary_page_offset()
                .and_then(|v| u64::try_from(v).ok())
                .filter(|&d| d < data_page_offset);

            if let Some(dict_start) = dict_offset {
                let dict_end = data_page_offset.min(chunk_end);
                if dict_end > dict_start {
                    raw_regions.push(ByteRegion {
                        start: dict_start,
                        end: dict_end,
                        kind: RegionKind::DictionaryPage,
                        row_group: Some(rg_idx),
                        column_index: Some(col_idx),
                        column_name: Some(col_name.clone()),
                        page_index: None,
                        compression: Some(compression.clone()),
                        uncompressed_bytes: None,
                        row_count: None,
                        min_value: None,
                        max_value: None,
                        null_count: None,
                        is_null_page: None,
                    });
                }
            }

            let rg_rows = u64::try_from(rg.num_rows()).unwrap_or(0);
            let page_count = emit_data_page_regions(
                &mut raw_regions,
                rg_idx,
                col_idx,
                &col_name,
                &compression,
                data_page_offset.min(chunk_end),
                chunk_end,
                file_size,
                rg_rows,
                uncompressed_bytes,
                rg_page_index.offset_index(col_idx),
                chunk_col_index,
                (&min_value, &max_value, null_count),
            );

            if let (Some(off), Some(len)) =
                (chunk.bloom_filter_offset(), chunk.bloom_filter_length())
            {
                push_aux_region(
                    &mut raw_regions,
                    off,
                    i64::from(len),
                    file_size,
                    RegionKind::BloomFilter,
                    rg_idx,
                    col_idx,
                    &col_name,
                );
            }
            if let (Some(off), Some(len)) =
                (chunk.column_index_offset(), chunk.column_index_length())
            {
                push_aux_region(
                    &mut raw_regions,
                    off,
                    i64::from(len),
                    file_size,
                    RegionKind::ColumnIndex,
                    rg_idx,
                    col_idx,
                    &col_name,
                );
            }
            if let (Some(off), Some(len)) =
                (chunk.offset_index_offset(), chunk.offset_index_length())
            {
                push_aux_region(
                    &mut raw_regions,
                    off,
                    i64::from(len),
                    file_size,
                    RegionKind::OffsetIndex,
                    rg_idx,
                    col_idx,
                    &col_name,
                );
            }

            chunks.push(ColumnChunkSummary {
                row_group: rg_idx,
                column_index: col_idx,
                column_name: col_name,
                start_offset: chunk_start,
                end_offset: chunk_end,
                compressed_bytes,
                uncompressed_bytes,
                compression,
                num_values,
                has_dictionary: dict_offset.is_some(),
                has_bloom_filter: has_bloom,
                has_page_index: has_page_idx,
                page_count,
                min_value,
                max_value,
                null_count,
                boundary_order,
            });
        }

        row_groups.push(RowGroupInfo {
            index: rg_idx,
            num_rows: u64::try_from(rg.num_rows()).unwrap_or(0),
            total_compressed_bytes: rg_compressed,
            total_uncompressed_bytes: rg_uncompressed,
            start_offset: if rg_start == u64::MAX { 0 } else { rg_start },
            end_offset: rg_end,
        });
    }

    for (col_idx, col_info) in columns.iter_mut().enumerate() {
        // Page order inside each chunk says nothing about order between row groups:
        // single-page chunks are trivially ASCENDING even in a fully shuffled file.
        if num_row_groups < 2 {
            continue;
        }
        let Some(order) = row_group_order(metadata, col_idx, &schema.column(col_idx)) else {
            continue;
        };
        let merged = match col_info.boundary_order.as_deref() {
            Some(pages) if order == CONSTANT_ORDER || pages == order => continue,
            None if order == CONSTANT_ORDER => continue,
            Some(_) => "UNORDERED",
            None => order,
        };
        col_info.boundary_order = Some(merged.to_string());
    }

    if footer_len > 0 {
        raw_regions.push(make_simple_region(
            footer_offset,
            file_size.saturating_sub(8),
            RegionKind::FooterMetadata,
        ));
    }
    raw_regions.push(make_simple_region(
        file_size.saturating_sub(8),
        file_size,
        RegionKind::FooterLengthAndMagic,
    ));

    let regions = normalize_partition(raw_regions, file_size);

    Ok(ParquetFileMap {
        file_name: file_name.to_string(),
        file_size,
        sha256,
        num_rows,
        num_row_groups,
        num_columns,
        created_by: file_meta.created_by().map(ToOwned::to_owned),
        format_version: file_meta.version(),
        footer_offset,
        footer_len,
        has_page_index: file_has_page_index,
        has_bloom_filters: file_has_bloom_filters,
        columns,
        row_groups,
        chunks,
        regions,
    })
}

#[allow(clippy::too_many_arguments)]
fn emit_data_page_regions(
    out: &mut Vec<ByteRegion>,
    rg_idx: usize,
    col_idx: usize,
    col_name: &str,
    compression: &str,
    data_start: u64,
    chunk_end: u64,
    file_size: u64,
    rg_rows: u64,
    uncompressed_bytes: u64,
    offset_idx: Option<&parquet::file::page_index::offset_index::OffsetIndexMetaData>,
    col_idx_meta: Option<&ColumnIndexMetaData>,
    chunk_stats: (&Option<String>, &Option<String>, Option<u64>),
) -> usize {
    if let Some(oi) = offset_idx {
        let locations = oi.page_locations();
        if !locations.is_empty() {
            for (p_idx, loc) in locations.iter().enumerate() {
                let start = u64::try_from(loc.offset)
                    .unwrap_or(data_start)
                    .min(file_size);
                let size = u64::try_from(loc.compressed_page_size).unwrap_or(0);
                let end = start.saturating_add(size).min(file_size);
                if end <= start {
                    continue;
                }
                let next_first_row = locations
                    .get(p_idx + 1)
                    .and_then(|n| u64::try_from(n.first_row_index).ok())
                    .unwrap_or(rg_rows);
                let this_first_row = u64::try_from(loc.first_row_index).unwrap_or(0);
                let page_rows = next_first_row.saturating_sub(this_first_row);
                let (p_min, p_max, p_nulls, p_is_null) = extract_page_stats(col_idx_meta, p_idx);

                out.push(ByteRegion {
                    start,
                    end,
                    kind: RegionKind::DataPage,
                    row_group: Some(rg_idx),
                    column_index: Some(col_idx),
                    column_name: Some(col_name.to_string()),
                    page_index: Some(p_idx),
                    compression: Some(compression.to_string()),
                    uncompressed_bytes: None,
                    row_count: Some(page_rows),
                    min_value: p_min,
                    max_value: p_max,
                    null_count: p_nulls,
                    is_null_page: p_is_null,
                });
            }
            return locations.len();
        }
    }

    if chunk_end > data_start {
        out.push(ByteRegion {
            start: data_start,
            end: chunk_end,
            kind: RegionKind::DataPage,
            row_group: Some(rg_idx),
            column_index: Some(col_idx),
            column_name: Some(col_name.to_string()),
            page_index: None,
            compression: Some(compression.to_string()),
            uncompressed_bytes: Some(uncompressed_bytes),
            row_count: Some(rg_rows),
            min_value: chunk_stats.0.clone(),
            max_value: chunk_stats.1.clone(),
            null_count: chunk_stats.2,
            is_null_page: None,
        });
    }
    1
}

#[allow(clippy::too_many_arguments)]
fn push_aux_region(
    out: &mut Vec<ByteRegion>,
    offset: i64,
    length: i64,
    file_size: u64,
    kind: RegionKind,
    rg_idx: usize,
    col_idx: usize,
    col_name: &str,
) {
    let Ok(start) = u64::try_from(offset) else {
        return;
    };
    let Ok(len) = u64::try_from(length) else {
        return;
    };
    if len == 0 || start >= file_size {
        return;
    }
    let end = start.saturating_add(len).min(file_size);
    if end <= start {
        return;
    }
    out.push(ByteRegion {
        start,
        end,
        kind,
        row_group: Some(rg_idx),
        column_index: Some(col_idx),
        column_name: Some(col_name.to_string()),
        page_index: None,
        compression: None,
        uncompressed_bytes: None,
        row_count: None,
        min_value: None,
        max_value: None,
        null_count: None,
        is_null_page: None,
    });
}

fn make_simple_region(start: u64, end: u64, kind: RegionKind) -> ByteRegion {
    ByteRegion {
        start,
        end,
        kind,
        row_group: None,
        column_index: None,
        column_name: None,
        page_index: None,
        compression: None,
        uncompressed_bytes: None,
        row_count: None,
        min_value: None,
        max_value: None,
        null_count: None,
        is_null_page: None,
    }
}

/// Sorts raw regions, trims any overlapping malformed ranges defensively, and
/// inserts [`RegionKind::UnmappedPadding`] so the output forms an exact
/// contiguous partition of `[0, file_size)`.
fn normalize_partition(mut raw: Vec<ByteRegion>, file_size: u64) -> Vec<ByteRegion> {
    raw.retain(|r| r.start < file_size && r.end > r.start);
    for r in &mut raw {
        r.end = r.end.min(file_size);
    }
    raw.sort_by_key(|r| (r.start, r.end));

    let mut out = Vec::with_capacity(raw.len() + 8);
    let mut cursor = 0_u64;

    for mut region in raw {
        if region.end <= cursor {
            continue;
        }
        if region.start > cursor {
            out.push(make_simple_region(
                cursor,
                region.start,
                RegionKind::UnmappedPadding,
            ));
        } else if region.start < cursor {
            region.start = cursor;
        }
        if region.end > region.start {
            cursor = region.end;
            out.push(region);
        }
    }

    if cursor < file_size {
        out.push(make_simple_region(
            cursor,
            file_size,
            RegionKind::UnmappedPadding,
        ));
    }

    out
}

fn extract_chunk_stats(
    chunk: &ColumnChunkMetaData,
) -> (Option<String>, Option<String>, Option<u64>) {
    let Some(stats) = chunk.statistics() else {
        return (None, None, None);
    };
    let null_count = stats.null_count_opt();
    let (min_val, max_val) = match stats {
        Statistics::Boolean(s) => (
            s.min_opt().map(|v| v.to_string()),
            s.max_opt().map(|v| v.to_string()),
        ),
        Statistics::Int32(s) => (
            s.min_opt().map(|v| v.to_string()),
            s.max_opt().map(|v| v.to_string()),
        ),
        Statistics::Int64(s) => (
            s.min_opt().map(|v| v.to_string()),
            s.max_opt().map(|v| v.to_string()),
        ),
        Statistics::Int96(s) => (
            s.min_opt().map(|v| format!("{v}")),
            s.max_opt().map(|v| format!("{v}")),
        ),
        Statistics::Float(s) => (
            s.min_opt().map(ToString::to_string),
            s.max_opt().map(ToString::to_string),
        ),
        Statistics::Double(s) => (
            s.min_opt().map(ToString::to_string),
            s.max_opt().map(ToString::to_string),
        ),
        Statistics::ByteArray(s) => (
            s.min_opt().map(|v| format_bytes_preview(v.data())),
            s.max_opt().map(|v| format_bytes_preview(v.data())),
        ),
        Statistics::FixedLenByteArray(s) => (
            s.min_opt().map(|v| format_bytes_preview(v.data())),
            s.max_opt().map(|v| format_bytes_preview(v.data())),
        ),
    };
    (min_val, max_val, null_count)
}

fn extract_boundary_order(col_idx: Option<&ColumnIndexMetaData>) -> Option<String> {
    let order = col_idx?.get_boundary_order()?;
    let s = format!("{order:?}").to_ascii_uppercase();
    Some(if s.contains("ASCENDING") {
        "ASCENDING".to_string()
    } else if s.contains("DESCENDING") {
        "DESCENDING".to_string()
    } else {
        "UNORDERED".to_string()
    })
}

/// Marker returned by [`row_group_order`] when every row group holds one identical value.
const CONSTANT_ORDER: &str = "CONSTANT";

/// Classifies how a column's `[min, max]` ranges progress across row groups.
///
/// Returns `ASCENDING` / `DESCENDING` only when consecutive ranges do not overlap
/// (a shared boundary value is allowed), which is what makes row-group pruning work.
/// Returns `None` when statistics are missing or have no defined sort order.
fn row_group_order(
    metadata: &ParquetMetaData,
    col_idx: usize,
    descr: &ColumnDescriptor,
) -> Option<&'static str> {
    let unsigned = match descr.sort_order() {
        SortOrder::SIGNED | SortOrder::TOTAL_ORDER => false,
        SortOrder::UNSIGNED => true,
        SortOrder::UNDEFINED | SortOrder::INT96_TIMESTAMP => return None,
    };
    let mut ascending = true;
    let mut descending = true;
    let mut prev: Option<&Statistics> = None;
    for rg in metadata.row_groups() {
        let chunk = rg.columns().get(col_idx)?;
        let stats = chunk.statistics()?;
        // All-null chunks carry no min/max and cannot break the ordering.
        if stats.null_count_opt() == u64::try_from(chunk.num_values()).ok() {
            continue;
        }
        if let Some(before) = prev {
            ascending &= stats_max_le_min(before, stats, unsigned)?;
            descending &= stats_max_le_min(stats, before, unsigned)?;
        }
        prev = Some(stats);
    }
    prev?;
    Some(match (ascending, descending) {
        (true, true) => CONSTANT_ORDER,
        (true, false) => "ASCENDING",
        (false, true) => "DESCENDING",
        (false, false) => "UNORDERED",
    })
}

/// Returns whether `lower.max <= upper.min` under the column's sort order.
fn stats_max_le_min(lower: &Statistics, upper: &Statistics, unsigned: bool) -> Option<bool> {
    Some(match (lower, upper) {
        (Statistics::Boolean(a), Statistics::Boolean(b)) => a.max_opt()? <= b.min_opt()?,
        (Statistics::Int32(a), Statistics::Int32(b)) if unsigned => {
            a.max_opt()?.cast_unsigned() <= b.min_opt()?.cast_unsigned()
        }
        (Statistics::Int64(a), Statistics::Int64(b)) if unsigned => {
            a.max_opt()?.cast_unsigned() <= b.min_opt()?.cast_unsigned()
        }
        (Statistics::Int32(a), Statistics::Int32(b)) => a.max_opt()? <= b.min_opt()?,
        (Statistics::Int64(a), Statistics::Int64(b)) => a.max_opt()? <= b.min_opt()?,
        (Statistics::Float(a), Statistics::Float(b)) => a.max_opt()? <= b.min_opt()?,
        (Statistics::Double(a), Statistics::Double(b)) => a.max_opt()? <= b.min_opt()?,
        (Statistics::ByteArray(a), Statistics::ByteArray(b)) if unsigned => {
            a.max_opt()?.data() <= b.min_opt()?.data()
        }
        (Statistics::FixedLenByteArray(a), Statistics::FixedLenByteArray(b)) if unsigned => {
            a.max_opt()?.data() <= b.min_opt()?.data()
        }
        // INT96 and signed byte-array decimals have no portable byte comparison.
        _ => return None,
    })
}

fn extract_page_stats(
    col_idx: Option<&ColumnIndexMetaData>,
    page_idx: usize,
) -> (Option<String>, Option<String>, Option<u64>, Option<bool>) {
    let Some(ci) = col_idx else {
        return (None, None, None, None);
    };
    match ci {
        ColumnIndexMetaData::BOOLEAN(idx) => (
            idx.min_value(page_idx).map(|v| v.to_string()),
            idx.max_value(page_idx).map(|v| v.to_string()),
            idx.null_count(page_idx).and_then(|v| u64::try_from(v).ok()),
            Some(idx.is_null_page(page_idx)),
        ),
        ColumnIndexMetaData::INT32(idx) => (
            idx.min_value(page_idx).map(|v| v.to_string()),
            idx.max_value(page_idx).map(|v| v.to_string()),
            idx.null_count(page_idx).and_then(|v| u64::try_from(v).ok()),
            Some(idx.is_null_page(page_idx)),
        ),
        ColumnIndexMetaData::INT64(idx) => (
            idx.min_value(page_idx).map(|v| v.to_string()),
            idx.max_value(page_idx).map(|v| v.to_string()),
            idx.null_count(page_idx).and_then(|v| u64::try_from(v).ok()),
            Some(idx.is_null_page(page_idx)),
        ),
        ColumnIndexMetaData::INT96(idx) => (
            idx.min_value(page_idx).map(|v| format!("{v}")),
            idx.max_value(page_idx).map(|v| format!("{v}")),
            idx.null_count(page_idx).and_then(|v| u64::try_from(v).ok()),
            Some(idx.is_null_page(page_idx)),
        ),
        ColumnIndexMetaData::FLOAT(idx) => (
            idx.min_value(page_idx).map(ToString::to_string),
            idx.max_value(page_idx).map(ToString::to_string),
            idx.null_count(page_idx).and_then(|v| u64::try_from(v).ok()),
            Some(idx.is_null_page(page_idx)),
        ),
        ColumnIndexMetaData::DOUBLE(idx) => (
            idx.min_value(page_idx).map(ToString::to_string),
            idx.max_value(page_idx).map(ToString::to_string),
            idx.null_count(page_idx).and_then(|v| u64::try_from(v).ok()),
            Some(idx.is_null_page(page_idx)),
        ),
        ColumnIndexMetaData::BYTE_ARRAY(idx) => (
            idx.min_value(page_idx).map(format_bytes_preview),
            idx.max_value(page_idx).map(format_bytes_preview),
            idx.null_count(page_idx).and_then(|v| u64::try_from(v).ok()),
            Some(idx.is_null_page(page_idx)),
        ),
        ColumnIndexMetaData::FIXED_LEN_BYTE_ARRAY(idx) => (
            idx.min_value(page_idx).map(format_bytes_preview),
            idx.max_value(page_idx).map(format_bytes_preview),
            idx.null_count(page_idx).and_then(|v| u64::try_from(v).ok()),
            Some(idx.is_null_page(page_idx)),
        ),
    }
}

fn format_bytes_preview(bytes: &[u8]) -> String {
    const MAX_CHARS: usize = 32;
    if let Ok(s) = std::str::from_utf8(bytes) {
        if s.chars().all(|c| !c.is_control()) {
            let truncated: String = s.chars().take(MAX_CHARS).collect();
            return if s.chars().count() > MAX_CHARS {
                format!("{truncated}...")
            } else {
                truncated
            };
        }
    }
    let hex_str = hex::encode(&bytes[..bytes.len().min(16)]);
    if bytes.len() > 16 {
        format!("0x{hex_str}...")
    } else {
        format!("0x{hex_str}")
    }
}
