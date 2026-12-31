//! Structural byte-region types for a decoded Parquet file.

use serde::{Deserialize, Serialize};

/// Category of a byte range inside a Parquet file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RegionKind {
    /// Leading 4-byte `"PAR1"` magic header.
    MagicHeader,
    /// Dictionary page at the start of a column chunk.
    DictionaryPage,
    /// Individual data page (when OffsetIndex is present) or whole column chunk data region.
    DataPage,
    /// Split-block Bloom filter for a column chunk.
    BloomFilter,
    /// ColumnIndex page statistics structure.
    ColumnIndex,
    /// OffsetIndex page location structure.
    OffsetIndex,
    /// Thrift-encoded `FileMetaData` footer payload.
    FooterMetadata,
    /// Trailing 4-byte footer length + 4-byte `"PAR1"` magic.
    FooterLengthAndMagic,
    /// Unmapped gap or alignment padding between known regions.
    UnmappedPadding,
}

impl RegionKind {
    /// Returns true if this region holds Parquet metadata or index structures rather than row data.
    pub fn is_metadata(self) -> bool {
        matches!(
            self,
            Self::MagicHeader
                | Self::BloomFilter
                | Self::ColumnIndex
                | Self::OffsetIndex
                | Self::FooterMetadata
                | Self::FooterLengthAndMagic
        )
    }

    /// Returns true if this region holds column data (dictionary or data pages).
    pub fn is_column_data(self) -> bool {
        matches!(self, Self::DictionaryPage | Self::DataPage)
    }

    /// Short human-readable label for terminal and UI rendering.
    pub fn label(self) -> &'static str {
        match self {
            Self::MagicHeader => "header",
            Self::DictionaryPage => "dictionary",
            Self::DataPage => "data_page",
            Self::BloomFilter => "bloom_filter",
            Self::ColumnIndex => "column_index",
            Self::OffsetIndex => "offset_index",
            Self::FooterMetadata => "footer",
            Self::FooterLengthAndMagic => "footer_magic",
            Self::UnmappedPadding => "padding",
        }
    }
}

/// Half-open byte interval `[start, end)` mapped to a Parquet structure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ByteRegion {
    /// Inclusive start byte offset in the file.
    pub start: u64,
    /// Exclusive end byte offset in the file.
    pub end: u64,
    /// Structural kind of this byte region.
    pub kind: RegionKind,
    /// Zero-based row group index, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_group: Option<usize>,
    /// Zero-based leaf column index, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column_index: Option<usize>,
    /// Dot-separated leaf column name (e.g. `event_date` or `user.address.zip`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column_name: Option<String>,
    /// Zero-based page index inside the column chunk when `OffsetIndex` is present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_index: Option<usize>,
    /// Compression codec name for column chunk regions.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compression: Option<String>,
    /// Uncompressed size in bytes when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uncompressed_bytes: Option<u64>,
    /// Row count covered by this page or chunk when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    /// Formatted minimum statistic value, if present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_value: Option<String>,
    /// Formatted maximum statistic value, if present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_value: Option<String>,
    /// Null count statistic, if present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_count: Option<u64>,
    /// True if Parquet `ColumnIndex` marks this data page as 100% null.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_null_page: Option<bool>,
}

impl ByteRegion {
    /// Byte length of this region.
    pub fn len(&self) -> u64 {
        self.end.saturating_sub(self.start)
    }

    /// Returns true if the region covers zero bytes.
    pub fn is_empty(&self) -> bool {
        self.end <= self.start
    }
}

/// Summary metadata for a single leaf column across the whole Parquet file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnInfo {
    /// Zero-based leaf column index in the Parquet schema.
    pub index: usize,
    /// Dot-separated leaf column path.
    pub name: String,
    /// Physical Parquet type (e.g. `INT64`, `BYTE_ARRAY`).
    pub physical_type: String,
    /// Optional logical type description (e.g. `DATE`, `STRING`, `TIMESTAMP`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logical_type: Option<String>,
    /// Total compressed bytes across all row groups.
    pub total_compressed_bytes: u64,
    /// Total uncompressed bytes across all row groups.
    pub total_uncompressed_bytes: u64,
    /// Whether any row group has a Bloom filter for this column.
    pub has_bloom_filter: bool,
    /// Whether any row group has a ColumnIndex/OffsetIndex for this column.
    pub has_page_index: bool,
    /// Physical ordering of the column across the whole file (`ASCENDING`, `DESCENDING`, `UNORDERED`).
    ///
    /// Combines ColumnIndex page order inside each chunk with the min/max ranges across
    /// row groups; files without a ColumnIndex are classified by row-group ranges alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundary_order: Option<String>,
}

/// Summary metadata for a single Parquet row group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowGroupInfo {
    /// Zero-based row group index.
    pub index: usize,
    /// Number of rows stored in this row group.
    pub num_rows: u64,
    /// Total compressed bytes across all column chunks in this row group.
    pub total_compressed_bytes: u64,
    /// Total uncompressed bytes across all column chunks in this row group.
    pub total_uncompressed_bytes: u64,
    /// Earliest byte offset of any chunk in this row group.
    pub start_offset: u64,
    /// Exclusive end byte offset of the last chunk in this row group.
    pub end_offset: u64,
}

/// Summary metadata for a single `(row_group, column)` chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnChunkSummary {
    /// Zero-based row group index.
    pub row_group: usize,
    /// Zero-based leaf column index.
    pub column_index: usize,
    /// Dot-separated leaf column name.
    pub column_name: String,
    /// Inclusive start byte offset of the chunk (dictionary or first data page).
    pub start_offset: u64,
    /// Exclusive end byte offset of the chunk.
    pub end_offset: u64,
    /// Compressed chunk size in bytes.
    pub compressed_bytes: u64,
    /// Uncompressed chunk size in bytes.
    pub uncompressed_bytes: u64,
    /// Compression codec name (e.g. `ZSTD`, `SNAPPY`, `UNCOMPRESSED`).
    pub compression: String,
    /// Number of values in this chunk.
    pub num_values: u64,
    /// Whether the chunk begins with a dictionary page.
    pub has_dictionary: bool,
    /// Whether the chunk has an associated Bloom filter.
    pub has_bloom_filter: bool,
    /// Whether the chunk has an OffsetIndex/ColumnIndex.
    pub has_page_index: bool,
    /// Number of data pages decoded via OffsetIndex (1 if no OffsetIndex).
    pub page_count: usize,
    /// Formatted chunk-level minimum value from Parquet statistics.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_value: Option<String>,
    /// Formatted chunk-level maximum value from Parquet statistics.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_value: Option<String>,
    /// Chunk-level null count from Parquet statistics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_count: Option<u64>,
    /// Page-level boundary order from Parquet `ColumnIndex` (`ASCENDING`, `DESCENDING`, `UNORDERED`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundary_order: Option<String>,
}

/// Complete structural byte-offset map of a single Parquet file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParquetFileMap {
    /// Logical file name (relative path or basename).
    pub file_name: String,
    /// Total file size in bytes.
    pub file_size: u64,
    /// Lowercase hex SHA-256 digest of the file.
    pub sha256: String,
    /// Total logical rows in the file.
    pub num_rows: u64,
    /// Number of row groups.
    pub num_row_groups: usize,
    /// Number of leaf columns.
    pub num_columns: usize,
    /// Parquet writer string (`created_by`), if present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_by: Option<String>,
    /// Parquet format version integer from `FileMetaData`.
    pub format_version: i32,
    /// Start byte offset of the Thrift `FileMetaData` footer.
    pub footer_offset: u64,
    /// Byte length of the Thrift `FileMetaData` footer (excluding the trailing 8 bytes).
    pub footer_len: u64,
    /// Whether the file includes any Page Index (`ColumnIndex` / `OffsetIndex`).
    pub has_page_index: bool,
    /// Whether the file includes any Split-Block Bloom Filters.
    pub has_bloom_filters: bool,
    /// Leaf column summaries ordered by schema index.
    pub columns: Vec<ColumnInfo>,
    /// Row group summaries ordered by index.
    pub row_groups: Vec<RowGroupInfo>,
    /// Per-(row_group, column) chunk summaries.
    pub chunks: Vec<ColumnChunkSummary>,
    /// Contiguous, sorted, non-overlapping partition covering `[0, file_size)`.
    pub regions: Vec<ByteRegion>,
}
