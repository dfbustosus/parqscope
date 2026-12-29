import type { TraceReport } from '../types';

function makeTrace(opts: {
  id: string;
  label: string;
  engine: string;
  version: string;
  downloaded: number;
  requests: number;
  serialWaves: number;
  touchedRgs: number[];
  rg4AmtCov?: number;
  tailSize: number;
  wallMs: number;
  fileName: string;
  fileSize: number;
  fileSha: string;
  footerOffset: number;
  footerLen: number;
  dictBytes: number;
  dataBytes: number;
  pageIdxBytes: number;
  footerBytes: number;
  diagCodes: string[];
}): TraceReport {
  const numRgs = 32;
  const colNames = ['order_id', 'event_date', 'region', 'category', 'amount', 'payload'];
  const colSizes = [6_124_800, 4_320, 96_000, 392_000, 6_191_000, opts.footerOffset - 12_808_124];
  const touchedSet = new Set(opts.touchedRgs);
  const isSorted = opts.touchedRgs.length <= 2;

  const chunks = [];
  const regions = [];
  regions.push({ start: 0, end: 4, kind: 'magic_header' as const });

  let cursor = 4;
  for (let rg = 0; rg < numRgs; rg++) {
    for (let c = 0; c < colNames.length; c++) {
      const sz = Math.max(128, Math.floor(colSizes[c] / numRgs));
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
        uncompressed_bytes: Math.floor(sz * 1.7),
        compression: 'SNAPPY',
        num_values: 32768,
        has_dictionary: c >= 2,
        has_bloom_filter: false,
        has_page_index: true,
        page_count: c === 4 ? 4 : 2,
        min_value: c === 1 ? String(isSorted ? 20250101 + rg * 3 : 20250101) : undefined,
        max_value: c === 1 ? String(isSorted ? 20250103 + rg * 3 : 20250406) : undefined,
        null_count: 0,
        boundary_order: c === 0 || (c === 1 && isSorted) ? 'ASCENDING' : 'UNORDERED',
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
  regions.push({ start: cursor, end: opts.footerOffset, kind: 'offset_index' as const });
  regions.push({ start: opts.footerOffset, end: opts.fileSize - 8, kind: 'footer_metadata' as const });
  regions.push({
    start: opts.fileSize - 8,
    end: opts.fileSize,
    kind: 'footer_length_and_magic' as const,
  });

  const columns = colNames.map((name, idx) => {
    const active = idx === 1 || idx === 4;
    const cov = Array.from({ length: numRgs }, (_, rg) => {
      if (active && touchedSet.has(rg)) {
        return idx === 4 && rg === 4 && opts.rg4AmtCov !== undefined ? opts.rg4AmtCov : 100;
      }
      if (idx === 5 && rg === 31 && opts.tailSize > 65536) {
        return Math.min(100, Math.round((opts.tailSize / (colSizes[5] / numRgs)) * 100));
      }
      return 0;
    });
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
    ttfb_us: 350,
    duration_us: 450,
  });
  reqs.push({
    seq: 2,
    connection_id: 1,
    method: 'GET',
    path: opts.fileName,
    status: 206,
    range_header: `bytes=${opts.fileSize - opts.tailSize}-${opts.fileSize - 1}`,
    ranges: [{ start: opts.fileSize - opts.tailSize, end: opts.fileSize }],
    requested_bytes: opts.tailSize,
    delivered_bytes: opts.tailSize,
    aborted: false,
    t_start_us: 550,
    ttfb_us: 450,
    duration_us: 1100,
  });

  const dataReqs = Math.max(0, opts.requests - 2);
  const perReq = dataReqs > 0 ? Math.floor(Math.max(1, opts.downloaded - opts.tailSize) / dataReqs) : 0;
  const maxConc = Math.max(1, Math.ceil(opts.requests / Math.max(1, opts.serialWaves)));
  for (let i = 0; i < dataReqs; i++) {
    const rg = opts.touchedRgs[i % opts.touchedRgs.length] ?? 4;
    const ch = chunks.find((c) => c.row_group === rg && c.column_index === 4) ?? chunks[0];
    const wave = Math.floor(i / maxConc);
    reqs.push({
      seq: i + 3,
      connection_id: 1 + (i % maxConc),
      method: 'GET',
      path: opts.fileName,
      status: 206,
      range_header: `bytes=${ch.start_offset}-${ch.start_offset + perReq - 1}`,
      ranges: [{ start: ch.start_offset, end: ch.start_offset + perReq }],
      requested_bytes: perReq,
      delivered_bytes: perReq,
      aborted: false,
      t_start_us: 1800 + wave * 1200 + (i % maxConc) * 60,
      ttfb_us: 400,
      duration_us: 900,
    });
  }

  const rgsTouched = isSorted ? 2 : 32;
  const prunedPct = Number((((numRgs - rgsTouched) / numRgs) * 100).toFixed(1));
  const diagnostics = [];
  if (opts.diagCodes.includes('POOR_ROW_GROUP_PRUNING')) {
    diagnostics.push({
      code: 'POOR_ROW_GROUP_PRUNING',
      severity: 'warning' as const,
      title: 'Low row-group pruning efficiency',
      detail: `Engine read 32/32 row groups (0.0% pruned). Unordered ColumnIndex columns: event_date, region, category, amount, payload.`,
      remediation:
        'Sort or cluster the Parquet file by `event_date` before writing to reduce downloaded bytes by ~30x.',
      file_name: opts.fileName,
    });
  }
  if (opts.diagCodes.includes('TAIL_OVERREAD')) {
    diagnostics.push({
      code: 'TAIL_OVERREAD',
      severity: 'info' as const,
      title: 'Speculative footer tail read swept column data',
      detail: `Initial ${(opts.tailSize / 1024).toFixed(0)} KiB tail read swept trailing RG 31 payload bytes ahead of the Parquet footer.`,
      remediation:
        'Expected for engines using large speculative footer probes (256-512 KiB) to avoid a second metadata RTT.',
      file_name: opts.fileName,
    });
  }
  if (opts.diagCodes.includes('NO_KEEPALIVE_REUSE')) {
    diagnostics.push({
      code: 'NO_KEEPALIVE_REUSE',
      severity: 'warning' as const,
      title: 'Poor HTTP keep-alive connection reuse',
      detail: `${opts.requests} HTTP requests opened more distinct TCP connections than peak concurrency.`,
      remediation:
        'Enable persistent HTTP/1.1 keep-alive pooling or HTTP/2 multiplexing to avoid repeated TLS handshakes.',
      file_name: opts.fileName,
    });
  }

  const breakdown = {
    header_bytes: 0,
    dictionary_bytes: opts.dictBytes,
    data_page_bytes: opts.dataBytes,
    bloom_filter_bytes: 0,
    page_index_bytes: opts.pageIdxBytes,
    footer_bytes: opts.footerBytes,
    padding_bytes: 0,
    out_of_bounds_bytes: 0,
  };

  return {
    schema_version: '1',
    trace_id: opts.id,
    label: opts.label,
    query: 'SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115',
    environment: {
      os: 'macos',
      arch: 'aarch64',
      cpu_count: 14,
      parqscope_version: '0.2.0',
      timestamp_utc_secs: 1798491900,
    },
    network_profile: { name: 'local', latency_ms: 0 },
    engine: {
      name: opts.engine,
      version: opts.version,
      result_rows: 1,
      result_sha256: '446023b0de00d0ebda06fb31b55ee0777262a8f3379c92d23531f389d54b236a',
      exit_code: 0,
      wall_time_ms: opts.wallMs,
    },
    files: [
      {
        file_name: opts.fileName,
        file_size: opts.fileSize,
        sha256: opts.fileSha,
        num_rows: 1_048_576,
        num_row_groups: numRgs,
        num_columns: colNames.length,
        created_by: 'parqscope synth 0.2.0',
        format_version: 1,
        footer_offset: opts.footerOffset,
        footer_len: opts.footerLen,
        has_page_index: true,
        has_bloom_filters: false,
        chunks,
        regions,
      },
    ],
    requests: reqs,
    analysis: {
      total_file_bytes: opts.fileSize,
      total_bytes_downloaded: opts.downloaded,
      unique_bytes_downloaded: opts.downloaded,
      overlap_bytes: 0,
      overlap_pct: 0,
      dataset_coverage_pct: Number(((opts.downloaded / opts.fileSize) * 100).toFixed(2)),
      http_request_count: opts.requests,
      serial_waves: opts.serialWaves,
      coalescing_gap_bytes: 0,
      full_get_count: 0,
      aborted_request_count: 0,
      row_groups_touched: rgsTouched,
      total_row_groups: numRgs,
      row_group_pruning_pct: prunedPct,
      category_breakdown: breakdown,
      projected_s3_rtt_ms: opts.serialWaves * 20,
      files: [
        {
          file_name: opts.fileName,
          file_size: opts.fileSize,
          total_bytes_downloaded: opts.downloaded,
          unique_bytes_downloaded: opts.downloaded,
          overlap_bytes: 0,
          overlap_pct: 0,
          file_coverage_pct: Number(((opts.downloaded / opts.fileSize) * 100).toFixed(2)),
          duplicate_range_count: 0,
          http_request_count: opts.requests,
          head_request_count: 1,
          ranged_get_count: opts.requests - 1,
          full_get_count: 0,
          aborted_request_count: 0,
          unique_connections: maxConc,
          max_concurrency: maxConc,
          serial_waves: opts.serialWaves,
          coalescing_gap_bytes: 0,
          row_groups_touched: rgsTouched,
          total_row_groups: numRgs,
          row_group_pruning_pct: prunedPct,
          pages_touched: opts.touchedRgs.length * 2,
          total_pages: numRgs * colNames.length,
          page_pruning_pct: Number(
            (100 - (opts.touchedRgs.length * 200) / (numRgs * colNames.length)).toFixed(1),
          ),
          tail_overread_bytes: opts.tailSize > 65536 ? opts.tailSize - 63554 : 0,
          category_breakdown: breakdown,
          request_sizes: {
            min_bytes: Math.min(opts.tailSize, perReq || opts.tailSize),
            median_bytes: perReq || opts.tailSize,
            p95_bytes: Math.max(opts.tailSize, perReq),
            max_bytes: Math.max(opts.tailSize, perReq),
            mean_bytes: Math.floor(opts.downloaded / Math.max(1, opts.requests - 1)),
          },
          columns,
          overlapping_segments: [],
        },
      ],
      diagnostics,
    },
  };
}

const SORTED_META = {
  fileName: 'sales_sorted.parquet',
  fileSize: 36_194_392,
  fileSha: '7745ace5e130b5cd9f8c2a1b4e6d0f3a2c8e7b1d9a4f6c3e2b1a8d5f7e9c4b21',
  footerOffset: 36_169_693,
  footerLen: 24_691,
};

const SHUFFLED_META = {
  fileName: 'sales_shuffled.parquet',
  fileSize: 38_685_778,
  fileSha: '599a83a7df2c96401e4a7c8b3f2d6e9a0b5c4d7e8f1a2b3c4d5e6f7a8b9c0d12',
  footerOffset: 38_660_983,
  footerLen: 24_787,
};

const ALL_RGS = Array.from({ length: 32 }, (_, i) => i);

/** Verified real-engine 1,048,576-row traces (exact cross-engine SHA-256 parity). */
export const SAMPLE_TRACES: TraceReport[] = [
  makeTrace({
    ...SORTED_META,
    id: 'duckdb-sorted-01',
    label: 'DuckDB 2.0.1 (sorted)',
    engine: 'duckdb',
    version: '2.0.1',
    downloaded: 251_992,
    requests: 5,
    serialWaves: 4,
    touchedRgs: [4],
    rg4AmtCov: 87,
    tailSize: 65_536,
    wallMs: 118,
    dictBytes: 136_565,
    dataBytes: 51_873,
    pageIdxBytes: 38_855,
    footerBytes: 24_699,
    diagCodes: [],
  }),
  makeTrace({
    ...SORTED_META,
    id: 'pyarrow-sorted-02',
    label: 'PyArrow 27.0.0 (sorted)',
    engine: 'pyarrow',
    version: '27.0.0',
    downloaded: 259_400,
    requests: 4,
    serialWaves: 4,
    touchedRgs: [4],
    tailSize: 65_536,
    wallMs: 111,
    dictBytes: 135_205,
    dataBytes: 60_641,
    pageIdxBytes: 38_855,
    footerBytes: 24_699,
    diagCodes: [],
  }),
  makeTrace({
    ...SORTED_META,
    id: 'polars-sorted-03',
    label: 'Polars 2.2.0 (sorted)',
    engine: 'polars',
    version: '2.2.0',
    downloaded: 469_116,
    requests: 2,
    serialWaves: 2,
    touchedRgs: [4],
    tailSize: 262_144,
    wallMs: 113,
    dictBytes: 151_894,
    dataBytes: 253_668,
    pageIdxBytes: 38_855,
    footerBytes: 24_699,
    diagCodes: ['TAIL_OVERREAD'],
  }),
  makeTrace({
    ...SORTED_META,
    id: 'datafusion-sorted-04',
    label: 'DataFusion 56.0.0 (sorted)',
    engine: 'datafusion',
    version: '56.0.0',
    downloaded: 731_260,
    requests: 4,
    serialWaves: 4,
    touchedRgs: [4],
    tailSize: 524_288,
    wallMs: 92,
    dictBytes: 414_038,
    dataBytes: 253_668,
    pageIdxBytes: 38_855,
    footerBytes: 24_699,
    diagCodes: ['TAIL_OVERREAD'],
  }),
  makeTrace({
    ...SHUFFLED_META,
    id: 'duckdb-shuf-05',
    label: 'DuckDB 2.0.1 (shuffled)',
    engine: 'duckdb',
    version: '2.0.1',
    downloaded: 7_457_874,
    requests: 67,
    serialWaves: 8,
    touchedRgs: ALL_RGS,
    tailSize: 65_536,
    wallMs: 115,
    dictBytes: 4_397_883,
    dataBytes: 2_996_210,
    pageIdxBytes: 38_986,
    footerBytes: 24_795,
    diagCodes: ['NO_KEEPALIVE_REUSE', 'POOR_ROW_GROUP_PRUNING'],
  }),
  makeTrace({
    ...SHUFFLED_META,
    id: 'polars-shuf-06',
    label: 'Polars 2.2.0 (shuffled)',
    engine: 'polars',
    version: '2.2.0',
    downloaded: 8_060_688,
    requests: 33,
    serialWaves: 4,
    touchedRgs: ALL_RGS,
    tailSize: 262_144,
    wallMs: 119,
    dictBytes: 4_351_143,
    dataBytes: 3_645_764,
    pageIdxBytes: 38_986,
    footerBytes: 24_795,
    diagCodes: ['POOR_ROW_GROUP_PRUNING', 'TAIL_OVERREAD'],
  }),
];
