export interface ByteRange {
  start: number;
  end: number;
}

export interface ByteRegion {
  start: number;
  end: number;
  kind:
    | 'magic_header'
    | 'dictionary_page'
    | 'data_page'
    | 'bloom_filter'
    | 'column_index'
    | 'offset_index'
    | 'footer_metadata'
    | 'footer_length_and_magic'
    | 'unmapped_padding';
  row_group?: number;
  column_index?: number;
  column_name?: string;
  page_index?: number;
  compression?: string;
  row_count?: number;
  min_value?: string;
  max_value?: string;
  null_count?: number;
  is_null_page?: boolean;
}

export interface ColumnChunkSummary {
  row_group: number;
  column_index: number;
  column_name: string;
  start_offset: number;
  end_offset: number;
  compressed_bytes: number;
  uncompressed_bytes: number;
  compression: string;
  num_values: number;
  has_dictionary: boolean;
  has_bloom_filter: boolean;
  has_page_index: boolean;
  page_count: number;
  min_value?: string;
  max_value?: string;
  null_count?: number;
  boundary_order?: string;
}

export interface ParquetFileMap {
  file_name: string;
  file_size: number;
  sha256: string;
  num_rows: number;
  num_row_groups: number;
  num_columns: number;
  created_by?: string;
  format_version: number;
  footer_offset: number;
  footer_len: number;
  has_page_index: boolean;
  has_bloom_filters: boolean;
  chunks: ColumnChunkSummary[];
  regions: ByteRegion[];
}

export interface HttpRequestEvent {
  seq: number;
  connection_id: number;
  method: string;
  path: string;
  status: number;
  range_header?: string;
  ranges: ByteRange[];
  requested_bytes: number;
  delivered_bytes: number;
  aborted: boolean;
  t_start_us: number;
  ttfb_us: number;
  duration_us: number;
  user_agent?: string;
}

export interface ColumnAccessSummary {
  column_index: number;
  column_name: string;
  total_compressed_bytes: number;
  bytes_downloaded: number;
  unique_bytes_downloaded: number;
  overlap_bytes: number;
  row_groups_touched: number;
  total_row_groups: number;
  coverage_pct: number;
  row_group_coverage: number[];
}

export interface OverlapSegment {
  start: number;
  end: number;
  hit_count: number;
  request_seqs: number[];
}

export interface RegionCategoryBreakdown {
  header_bytes: number;
  dictionary_bytes: number;
  data_page_bytes: number;
  bloom_filter_bytes: number;
  page_index_bytes: number;
  footer_bytes: number;
  padding_bytes: number;
  out_of_bounds_bytes: number;
}

export interface FileTraceAnalysis {
  file_name: string;
  file_size: number;
  total_bytes_downloaded: number;
  unique_bytes_downloaded: number;
  overlap_bytes: number;
  overlap_pct: number;
  file_coverage_pct: number;
  duplicate_range_count: number;
  http_request_count: number;
  head_request_count: number;
  ranged_get_count: number;
  full_get_count: number;
  aborted_request_count: number;
  unique_connections: number;
  max_concurrency: number;
  serial_waves?: number;
  row_groups_touched: number;
  total_row_groups: number;
  row_group_pruning_pct: number;
  pages_touched: number;
  total_pages: number;
  page_pruning_pct: number;
  tail_overread_bytes: number;
  coalescing_gap_bytes?: number;
  category_breakdown: RegionCategoryBreakdown;
  request_sizes: {
    min_bytes: number;
    median_bytes: number;
    p95_bytes: number;
    max_bytes: number;
    mean_bytes: number;
  };
  columns: ColumnAccessSummary[];
  overlapping_segments: OverlapSegment[];
}

export interface Diagnostic {
  code: string;
  severity: 'info' | 'warning' | 'critical';
  title: string;
  detail: string;
  remediation: string;
  file_name?: string;
}

export interface LakehouseCategoryStats {
  category:
    | 'iceberg_metadata_json'
    | 'iceberg_manifest_list'
    | 'iceberg_manifest'
    | 'iceberg_delete_file'
    | 'iceberg_puffin'
    | 'iceberg_deletion_vector'
    | 'delta_log_json'
    | 'delta_checkpoint'
    | 'parquet_data'
    | 'list_objects'
    | 'other';
  request_count: number;
  bytes_downloaded: number;
  causal_waves: number;
}

export interface LakehouseSummary {
  format: 'iceberg' | 'delta' | 'hive_partitioned' | 'parquet_dataset';
  data_files_total: number;
  data_files_touched: number;
  file_pruning_pct: number;
  metadata_request_count: number;
  metadata_bytes_downloaded: number;
  metadata_waves: number;
  metadata_request_pct: number;
  metadata_bytes_pct: number;
  delete_file_request_count: number;
  delete_file_bytes_downloaded: number;
  categories: LakehouseCategoryStats[];
}

export interface TraceAnalysis {
  total_file_bytes: number;
  total_bytes_downloaded: number;
  unique_bytes_downloaded: number;
  overlap_bytes: number;
  overlap_pct: number;
  dataset_coverage_pct: number;
  http_request_count: number;
  full_get_count: number;
  aborted_request_count: number;
  row_groups_touched: number;
  total_row_groups: number;
  row_group_pruning_pct: number;
  category_breakdown: RegionCategoryBreakdown;
  serial_waves?: number;
  coalescing_gap_bytes?: number;
  projected_s3_rtt_ms: number;
  files: FileTraceAnalysis[];
  lakehouse?: LakehouseSummary;
  diagnostics: Diagnostic[];
}

export interface TraceReport {
  schema_version: string;
  trace_id: string;
  label?: string;
  query?: string;
  query_sha256?: string;
  environment: {
    os: string;
    arch: string;
    cpu_count: number;
    parqscope_version: string;
    timestamp_utc_secs: number;
  };
  network_profile: {
    name: string;
    latency_ms: number;
    bandwidth_mbps?: number;
  };
  engine: {
    name: string;
    version?: string;
    command?: string;
    result_rows?: number;
    result_sha256?: string;
    exit_code: number;
    wall_time_ms: number;
  };
  files: ParquetFileMap[];
  requests: HttpRequestEvent[];
  analysis: TraceAnalysis;
}
