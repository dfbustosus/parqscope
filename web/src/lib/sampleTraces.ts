import type { TraceReport } from '../types';

function makeTrace(opts: {
  id: string;
  label: string;
  engine: string;
  version: string;
  downloaded: number;
  requests: number;
  touchedRgs: number[];
  wallMs: number;
  fileName: string;
}): TraceReport {
  const numRgs = 32;
  const fileSize = 24_800_000;
  const colNames = ['order_id', 'event_date', 'region', 'category', 'amount', 'payload'];
  const colSizes = [2_400_000, 1_900_000, 1_600_000, 1_500_000, 6_400_000, 10_920_000];
  const touchedSet = new Set(opts.touchedRgs);

  const chunks = [];
  const regions = [];
  regions.push({ start: 0, end: 4, kind: 'magic_header' as const });

  let cursor = 4;
  for (let rg = 0; rg < numRgs; rg++) {
    for (let c = 0; c < colNames.length; c++) {
      const sz = Math.floor(colSizes[c] / numRgs);
      const start = cursor;
      const end = cursor + sz;
      cursor = end;
      chunks.push({
        row_group: rg,
        column_index: c,
        column_name: colNames[c],
        start_offset: start,
        end_offset: end,
        compressed_bytes: sz,
        uncompressed_bytes: Math.floor(sz * 1.9),
        compression: 'SNAPPY',
        num_values: 32768,
        has_dictionary: c === 2 || c === 3,
        has_bloom_filter: false,
        has_page_index: true,
        page_count: 4,
        min_value: c === 1 ? String(opts.touchedRgs.length <= 2 ? 20250101 + rg * 3 : 20250101) : undefined,
        max_value: c === 1 ? String(opts.touchedRgs.length <= 2 ? 20250103 + rg * 3 : 20250330) : undefined,
        null_count: 0,
        boundary_order:
          c === 0 || (c === 1 && opts.touchedRgs.length <= 2) ? 'ASCENDING' : 'UNORDERED',
      });
      regions.push({
        start,
        end,
        kind: 'data_page' as const,
        row_group: rg,
        column_index: c,
        column_name: colNames[c],
        compression: 'SNAPPY',
      });
    }
  }
  const footerStart = fileSize - 42_000;
  regions.push({ start: cursor, end: footerStart, kind: 'offset_index' as const });
  regions.push({ start: footerStart, end: fileSize - 8, kind: 'footer_metadata' as const });
  regions.push({ start: fileSize - 8, end: fileSize, kind: 'footer_length_and_magic' as const });

  const columns = colNames.map((name, idx) => {
    const active = idx === 1 || idx === 4;
    const cov = Array.from({ length: numRgs }, (_, rg) => (active && touchedSet.has(rg) ? 100 : 0));
    const rgTouched = cov.filter((v) => v > 0).length;
    const dl = active ? Math.floor((colSizes[idx] * rgTouched) / numRgs) : 0;
    return {
      column_index: idx,
      column_name: name,
      total_compressed_bytes: colSizes[idx],
      bytes_downloaded: dl,
      unique_bytes_downloaded: dl,
      overlap_bytes: 0,
      row_groups_touched: rgTouched,
      total_row_groups: numRgs,
      coverage_pct: Number(((dl / colSizes[idx]) * 100).toFixed(2)),
      row_group_coverage: cov,
    };
  });

  const reqs = [];
  reqs.push({
    seq: 1,
    connection_id: 1,
    method: 'HEAD',
    path: opts.fileName,
    status: 200,
    ranges: [],
    requested_bytes: 0,
    delivered_bytes: 0,
    aborted: false,
    t_start_us: 0,
    ttfb_us: 400,
    duration_us: 500,
  });
  reqs.push({
    seq: 2,
    connection_id: 1,
    method: 'GET',
    path: opts.fileName,
    status: 206,
    range_header: `bytes=${fileSize - 65536}-${fileSize - 1}`,
    ranges: [{ start: fileSize - 65536, end: fileSize }],
    requested_bytes: 65536,
    delivered_bytes: 65536,
    aborted: false,
    t_start_us: 600,
    ttfb_us: 500,
    duration_us: 1200,
  });

  const dataReqs = Math.max(1, opts.requests - 2);
  const perReq = Math.floor(Math.max(1, opts.downloaded - 65536) / dataReqs);
  for (let i = 0; i < dataReqs; i++) {
    const rg = opts.touchedRgs[i % opts.touchedRgs.length] ?? 0;
    const ch = chunks.find((c) => c.row_group === rg && c.column_index === 4) ?? chunks[0];
    reqs.push({
      seq: i + 3,
      connection_id: 1 + (i % 2),
      method: 'GET',
      path: opts.fileName,
      status: 206,
      range_header: `bytes=${ch.start_offset}-${ch.start_offset + perReq - 1}`,
      ranges: [{ start: ch.start_offset, end: ch.start_offset + perReq }],
      requested_bytes: perReq,
      delivered_bytes: perReq,
      aborted: false,
      t_start_us: 2000 + i * 750,
      ttfb_us: 420,
      duration_us: 950,
    });
  }

  const serialWaves = 2 + Math.ceil(dataReqs / 2);
  const prunedPct = Number((((numRgs - touchedSet.size) / numRgs) * 100).toFixed(1));
  const diagnostics =
    touchedSet.size >= 24
      ? [
          {
            code: 'POOR_ROW_GROUP_PRUNING',
            severity: 'warning' as const,
            title: 'Low row-group pruning efficiency',
            detail: `Engine read ${touchedSet.size}/${numRgs} row groups (${prunedPct}% pruned) because rows are shuffled across row groups.`,
            remediation:
              'Sort or cluster the Parquet file by `event_date` before writing to reduce downloaded bytes by ~28x-32x.',
            file_name: opts.fileName,
          },
        ]
      : [];

  return {
    schema_version: '1',
    trace_id: opts.id,
    label: opts.label,
    query: 'SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115',
    environment: {
      os: 'macos',
      arch: 'aarch64',
      cpu_count: 14,
      parqscope_version: '0.1.0',
      timestamp_utc_secs: 1798460000,
    },
    network_profile: { name: 'local', latency_ms: 0 },
    engine: {
      name: opts.engine,
      version: opts.version,
      result_rows: 1,
      result_sha256: '7c4e89b10e402849aa1033a1e912d0a19f029f5e6f41a21b9d837d09c419b102',
      exit_code: 0,
      wall_time_ms: opts.wallMs,
    },
    files: [
      {
        file_name: opts.fileName,
        file_size: fileSize,
        sha256: 'a'.repeat(64),
        num_rows: 1_048_576,
        num_row_groups: numRgs,
        num_columns: colNames.length,
        created_by: 'parqscope synth 0.1.0',
        format_version: 2,
        footer_offset: footerStart,
        footer_len: 41_992,
        has_page_index: true,
        has_bloom_filters: false,
        chunks,
        regions,
      },
    ],
    requests: reqs,
    analysis: {
      total_file_bytes: fileSize,
      total_bytes_downloaded: opts.downloaded,
      unique_bytes_downloaded: opts.downloaded,
      overlap_bytes: 0,
      overlap_pct: 0,
      dataset_coverage_pct: Number(((opts.downloaded / fileSize) * 100).toFixed(2)),
      http_request_count: opts.requests,
      serial_waves: serialWaves,
      coalescing_gap_bytes: 0,
      full_get_count: 0,
      aborted_request_count: 0,
      row_groups_touched: touchedSet.size,
      total_row_groups: numRgs,
      row_group_pruning_pct: prunedPct,
      category_breakdown: {
        header_bytes: 0,
        dictionary_bytes: 0,
        data_page_bytes: Math.max(0, opts.downloaded - 65536),
        bloom_filter_bytes: 0,
        page_index_bytes: 23_536,
        footer_bytes: 42_000,
        padding_bytes: 0,
        out_of_bounds_bytes: 0,
      },
      projected_s3_rtt_ms: serialWaves * 20,
      files: [
        {
          file_name: opts.fileName,
          file_size: fileSize,
          total_bytes_downloaded: opts.downloaded,
          unique_bytes_downloaded: opts.downloaded,
          overlap_bytes: 0,
          overlap_pct: 0,
          file_coverage_pct: Number(((opts.downloaded / fileSize) * 100).toFixed(2)),
          duplicate_range_count: 0,
          http_request_count: opts.requests,
          head_request_count: 1,
          ranged_get_count: opts.requests - 1,
          full_get_count: 0,
          aborted_request_count: 0,
          unique_connections: 2,
          max_concurrency: 2,
          serial_waves: serialWaves,
          coalescing_gap_bytes: 0,
          row_groups_touched: touchedSet.size,
          total_row_groups: numRgs,
          row_group_pruning_pct: prunedPct,
          pages_touched: touchedSet.size * 2,
          total_pages: numRgs * colNames.length,
          page_pruning_pct: Number((100 - (touchedSet.size * 200) / (numRgs * colNames.length)).toFixed(1)),
          tail_overread_bytes: 0,
          category_breakdown: {
            header_bytes: 0,
            dictionary_bytes: 0,
            data_page_bytes: Math.max(0, opts.downloaded - 65536),
            bloom_filter_bytes: 0,
            page_index_bytes: 23_536,
            footer_bytes: 42_000,
            padding_bytes: 0,
            out_of_bounds_bytes: 0,
          },
          request_sizes: {
            min_bytes: 65536,
            median_bytes: perReq,
            p95_bytes: perReq,
            max_bytes: Math.max(65536, perReq),
            mean_bytes: perReq,
          },
          columns,
          overlapping_segments: [],
        },
      ],
      diagnostics,
    },
  };
}

export const SAMPLE_TRACES: TraceReport[] = [
  makeTrace({
    id: 'duckdb-sorted-01',
    label: 'DuckDB (sorted)',
    engine: 'duckdb',
    version: '1.2.1',
    downloaded: 590_348,
    requests: 4,
    touchedRgs: [3],
    wallMs: 14,
    fileName: 'sales_sorted.parquet',
  }),
  makeTrace({
    id: 'duckdb-shuf-02',
    label: 'DuckDB (shuffled)',
    engine: 'duckdb',
    version: '1.2.1',
    downloaded: 16_582_180,
    requests: 35,
    touchedRgs: Array.from({ length: 32 }, (_, i) => i).filter((i) => i !== 23),
    wallMs: 84,
    fileName: 'sales_shuffled.parquet',
  }),
  makeTrace({
    id: 'polars-sorted-03',
    label: 'Polars (sorted)',
    engine: 'polars',
    version: '1.24.0',
    downloaded: 532_676,
    requests: 3,
    touchedRgs: [3],
    wallMs: 11,
    fileName: 'sales_sorted.parquet',
  }),
  makeTrace({
    id: 'polars-shuf-04',
    label: 'Polars (shuffled)',
    engine: 'polars',
    version: '1.24.0',
    downloaded: 16_787_701,
    requests: 34,
    touchedRgs: Array.from({ length: 32 }, (_, i) => i),
    wallMs: 79,
    fileName: 'sales_shuffled.parquet',
  }),
];
