import React, { useEffect, useMemo, useState } from 'react';
import type { TraceReport } from './types';
import { SAMPLE_TRACES } from './lib/sampleTraces';
import { coverageColor, formatBytes, regionColor, traceLabel } from './lib/format';
import { buildShareSvg, decodeShareHash, downloadPng2x, encodeShareHash } from './lib/shareCard';

type ViewTab = 'heatmap' | 'bytemap' | 'waterfall' | 'diff' | 'diagnostics' | 'card';

function readCsrfToken(): string {
  const meta = document.querySelector('meta[name="parqscope-token"]');
  const val = meta?.getAttribute('content') ?? '';
  return val === '__PARQSCOPE_TOKEN__' ? '' : val;
}

export function App() {
  const [traces, setTraces] = useState<TraceReport[]>(SAMPLE_TRACES);
  const [activeIdx, setActiveIdx] = useState(0);
  const [activeFileIdx, setActiveFileIdx] = useState(0);
  const [compareIdx, setCompareIdx] = useState(1);
  const [tab, setTab] = useState<ViewTab>('heatmap');
  const [selectedCell, setSelectedCell] = useState<{ col: number; rg: number }>({ col: 1, rg: 3 });
  const [simRttMs, setSimRttMs] = useState(20);
  const [cardTheme, setCardTheme] = useState<'dark' | 'light'>('dark');
  const [localBackend, setLocalBackend] = useState(false);
  const [busy, setBusy] = useState(false);
  const [toast, setToast] = useState<string | null>(null);

  // Local runner form state
  const [runPath, setRunPath] = useState('');
  const [runQuery, setRunQuery] = useState(
    'SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115',
  );
  const [runEngine, setRunEngine] = useState('auto');

  const showToast = (msg: string) => {
    setToast(msg);
    setTimeout(() => setToast(null), 2600);
  };

  useEffect(() => {
    let cancelled = false;
    async function init() {
      if (window.location.hash.startsWith('#share=v1.')) {
        try {
          const decoded = await decodeShareHash(window.location.hash);
          if (decoded && !cancelled) {
            setTraces([decoded]);
            setActiveIdx(0);
            setCompareIdx(0);
            showToast('Loaded shared trace from URL hash');
            return;
          }
        } catch {
          // fall through to API / sample traces
        }
      }
      try {
        const res = await fetch('/api/traces');
        if (res.ok) {
          const data = (await res.json()) as { traces: TraceReport[] };
          if (!cancelled) {
            setLocalBackend(true);
            if (data.traces && data.traces.length > 0) {
              setTraces(data.traces);
              setActiveIdx(0);
              setCompareIdx(Math.min(1, data.traces.length - 1));
            }
          }
        }
      } catch {
        // Static GitHub Pages Playground mode
      }
    }
    void init();
    return () => {
      cancelled = true;
    };
  }, []);

  const current = traces[Math.min(activeIdx, traces.length - 1)] ?? SAMPLE_TRACES[0];
  const compare = traces[Math.min(compareIdx, traces.length - 1)] ?? current;
  const clampedFileIdx = Math.min(activeFileIdx, Math.max(0, current.analysis.files.length - 1));
  const fileAnalysis = current.analysis.files[clampedFileIdx];
  const fileMap = current.files[clampedFileIdx];
  const lakehouse = current.analysis.lakehouse;

  const causalWaves = useMemo(() => {
    if (typeof current.analysis.serial_waves === 'number' && current.analysis.serial_waves > 0) {
      return current.analysis.serial_waves;
    }
    const conc = Math.max(1, fileAnalysis?.max_concurrency ?? 1);
    return Math.ceil(current.analysis.http_request_count / conc);
  }, [current, fileAnalysis]);

  const projectedRttMs = useMemo(() => causalWaves * simRttMs, [causalWaves, simRttMs]);

  const selectedChunk = useMemo(() => {
    if (!fileMap) return undefined;
    return fileMap.chunks.find(
      (c) => c.column_index === selectedCell.col && c.row_group === selectedCell.rg,
    );
  }, [fileMap, selectedCell]);

  const svgMarkup = useMemo(() => buildShareSvg(traces, cardTheme), [traces, cardTheme]);

  async function handleRunDemo() {
    setBusy(true);
    try {
      const res = await fetch('/api/demo', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Parqscope-Token': readCsrfToken(),
        },
        body: JSON.stringify({ rows: 131072, row_group_rows: 4096 }),
      });
      if (!res.ok) throw new Error(await res.text());
      const data = (await res.json()) as { traces: TraceReport[] };
      if (data.traces?.length) {
        setTraces(data.traces);
        setActiveIdx(0);
        setCompareIdx(Math.min(1, data.traces.length - 1));
        showToast(`Ran live demo (${data.traces.length} traces)`);
      }
    } catch (err) {
      showToast(`Demo failed: ${String(err)}`);
    } finally {
      setBusy(false);
    }
  }

  async function handleLocalRun(e: React.FormEvent) {
    e.preventDefault();
    if (!runPath.trim()) return;
    setBusy(true);
    try {
      const res = await fetch('/api/run', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Parqscope-Token': readCsrfToken(),
        },
        body: JSON.stringify({
          path: runPath.trim(),
          query: runQuery.trim(),
          engine: runEngine,
        }),
      });
      if (!res.ok) throw new Error(await res.text());
      const report = (await res.json()) as TraceReport;
      setTraces((prev) => [report, ...prev]);
      setActiveIdx(0);
      showToast(`Traced ${traceLabel(report)}`);
    } catch (err) {
      showToast(`Run error: ${String(err)}`);
    } finally {
      setBusy(false);
    }
  }

  function handleFileImport(e: React.ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0];
    if (!file) return;
    const reader = new FileReader();
    reader.onload = () => {
      try {
        const parsed = JSON.parse(String(reader.result));
        const list: TraceReport[] = Array.isArray(parsed) ? parsed : [parsed];
        if (list.length > 0 && list[0].schema_version) {
          setTraces(list);
          setActiveIdx(0);
          setCompareIdx(Math.min(1, list.length - 1));
          showToast(`Imported ${list.length} trace(s) from ${file.name}`);
        } else {
          showToast('Invalid parqscope JSON trace file');
        }
      } catch {
        showToast('Failed to parse JSON file');
      }
    };
    reader.readAsText(file);
  }

  async function handleCopyShareLink() {
    try {
      const hash = await encodeShareHash(current);
      const url = `${window.location.origin}${window.location.pathname}${hash}`;
      await navigator.clipboard.writeText(url);
      showToast('Copied zero-backend #share=v1. permalink!');
    } catch {
      showToast('Unable to encode share permalink');
    }
  }

  function handleDownloadSvg() {
    const blob = new Blob([svgMarkup], { type: 'image/svg+xml' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `parqscope-${current.trace_id}.svg`;
    a.click();
    URL.revokeObjectURL(url);
  }

  const maxWaterfallTime = useMemo(() => {
    return Math.max(
      1,
      ...current.requests.map((r) => r.t_start_us + Math.max(1, r.duration_us)),
    );
  }, [current]);

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <h1>parqscope Studio</h1>
          <span>Parquet HTTP Range X-Ray</span>
          <span className="badge">{localBackend ? 'LOCAL 127.0.0.1' : 'PLAYGROUND'}</span>
        </div>
        <div className="controls-row">
          {localBackend && (
            <button className="btn btn-primary" disabled={busy} onClick={handleRunDemo}>
              {busy ? 'Running...' : 'Run Live Demo'}
            </button>
          )}
          <button className="btn" onClick={handleCopyShareLink}>
            Copy #share Link
          </button>
          <button className="btn" onClick={handleDownloadSvg}>
            Export SVG
          </button>
          <button
            className="btn"
            onClick={() => downloadPng2x(svgMarkup, `parqscope-${current.trace_id}@2x.png`)}
          >
            Export 2x PNG
          </button>
        </div>
      </header>

      {localBackend && (
        <form className="run-form" onSubmit={handleLocalRun}>
          <input
            type="text"
            placeholder="Local .parquet file or directory path..."
            value={runPath}
            onChange={(e) => setRunPath(e.target.value)}
          />
          <input
            type="text"
            placeholder="SQL query (FROM data ...)"
            value={runQuery}
            onChange={(e) => setRunQuery(e.target.value)}
          />
          <select
            className="select-box"
            value={runEngine}
            onChange={(e) => setRunEngine(e.target.value)}
          >
            <option value="auto">auto</option>
            <option value="duckdb">duckdb</option>
            <option value="polars">polars</option>
            <option value="datafusion">datafusion</option>
            <option value="probe">builtin-probe</option>
          </select>
          <button className="btn btn-primary" type="submit" disabled={busy}>
            Trace Query
          </button>
        </form>
      )}

      <div className="dropzone">
        <span>
          Inspecting <strong>{traces.length}</strong> trace(s). Load any local{' '}
          <code className="mono">parqscope --json</code> file client-side (zero upload):
        </span>
        <input type="file" accept=".json,application/json" onChange={handleFileImport} />
      </div>

      <div className="trace-pills">
        {traces.map((t, i) => (
          <button
            key={`${t.trace_id}-${i}`}
            className={`pill ${i === activeIdx ? 'active' : ''}`}
            onClick={() => {
              setActiveIdx(i);
              setActiveFileIdx(0);
            }}
          >
            <span className="pill-title">{traceLabel(t)}</span>
            <span className="pill-meta">
              {formatBytes(t.analysis.total_bytes_downloaded)} · {t.analysis.http_request_count}{' '}
              reqs · {t.analysis.row_group_pruning_pct.toFixed(1)}% pruned
            </span>
          </button>
        ))}
      </div>

      {lakehouse && (lakehouse.metadata_request_count > 0 || lakehouse.delete_file_request_count > 0) && (
        <div
          className="panel"
          style={{
            marginBottom: '12px',
            padding: '12px 16px',
            borderLeft: '3px solid var(--accent)',
          }}
        >
          <div style={{ display: 'flex', justifyContent: 'space-between', flexWrap: 'wrap', gap: '8px' }}>
            <div>
              <strong>
                {lakehouse.format === 'iceberg'
                  ? 'Apache Iceberg'
                  : lakehouse.format === 'delta'
                    ? 'Delta Lake'
                    : lakehouse.format === 'hive_partitioned'
                      ? 'Hive-Partitioned Dataset'
                      : 'Parquet Dataset'}{' '}
                Control-Plane Attribution
              </strong>
              <span className="muted" style={{ marginLeft: '10px', fontSize: '0.85rem' }}>
                {lakehouse.data_files_touched}/{lakehouse.data_files_total} data files touched (
                {lakehouse.file_pruning_pct.toFixed(1)}% file pruning)
              </span>
            </div>
            <div className="mono" style={{ fontSize: '0.85rem' }}>
              Meta: <strong>{lakehouse.metadata_request_count}</strong> reqs (
              {formatBytes(lakehouse.metadata_bytes_downloaded)}, {lakehouse.metadata_waves}w ·{' '}
              {lakehouse.metadata_request_pct.toFixed(1)}%)
              {lakehouse.delete_file_request_count > 0 && (
                <>
                  {' '}
                  · Deletes: <strong>{lakehouse.delete_file_request_count}</strong> reqs (
                  {formatBytes(lakehouse.delete_file_bytes_downloaded)})
                </>
              )}
            </div>
          </div>
          <div
            style={{
              display: 'flex',
              flexWrap: 'wrap',
              gap: '8px',
              marginTop: '8px',
              fontSize: '0.8rem',
            }}
          >
            {lakehouse.categories.map((cat) => (
              <span
                key={cat.category}
                className="badge"
                style={{ fontFamily: 'ui-monospace, monospace' }}
              >
                {cat.category.replace(/_/g, ' ')}: {cat.request_count} reqs ·{' '}
                {formatBytes(cat.bytes_downloaded)} · {cat.causal_waves}w
              </span>
            ))}
          </div>
        </div>
      )}

      {current.analysis.files.length > 1 && (
        <div
          className="panel"
          style={{
            marginBottom: '12px',
            padding: '10px 14px',
          }}
        >
          <div
            style={{
              display: 'flex',
              justifyContent: 'space-between',
              alignItems: 'center',
              marginBottom: '8px',
              fontSize: '0.85rem',
            }}
          >
            <strong>
              Multi-File Dataset ({current.analysis.files.length} Parquet files)
            </strong>
            <span className="muted">
              {current.analysis.files.filter((f) => f.http_request_count > 0).length} /{' '}
              {current.analysis.files.length} files touched — click a file to inspect its heatmap
            </span>
          </div>
          <div className="trace-pills" style={{ marginBottom: 0 }}>
            {current.analysis.files.map((fa, idx) => {
              const pruned = fa.http_request_count === 0;
              return (
                <button
                  key={`${fa.file_name}-${idx}`}
                  className={`pill ${idx === clampedFileIdx ? 'active' : ''}`}
                  style={pruned ? { opacity: 0.6 } : undefined}
                  onClick={() => {
                    setActiveFileIdx(idx);
                    setSelectedCell({ col: 0, rg: 0 });
                  }}
                >
                  <span className="pill-title mono" style={{ fontSize: '0.8rem' }}>
                    {fa.file_name}
                  </span>
                  <span className="pill-meta">
                    {pruned
                      ? 'PRUNED (0 B)'
                      : `${formatBytes(fa.total_bytes_downloaded)} · ${fa.http_request_count} reqs · ${fa.row_group_pruning_pct.toFixed(0)}% RG pruned`}
                  </span>
                </button>
              );
            })}
          </div>
        </div>
      )}

      <div className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-label">Downloaded</div>
          <div className="kpi-value text-accent">
            {formatBytes(current.analysis.total_bytes_downloaded)}
          </div>
          <div className="kpi-sub">
            {current.analysis.dataset_coverage_pct.toFixed(2)}% of{' '}
            {formatBytes(current.analysis.total_file_bytes)}
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">HTTP Requests</div>
          <div className="kpi-value">{current.analysis.http_request_count}</div>
          <div className="kpi-sub">
            {fileAnalysis?.unique_connections ?? 1} TCP conn(s) · peak conc{' '}
            {fileAnalysis?.max_concurrency ?? 1}
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Row-Group Pruning</div>
          <div className="kpi-value text-good">
            {current.analysis.row_group_pruning_pct.toFixed(1)}%
          </div>
          <div className="kpi-sub">
            {current.analysis.row_groups_touched} / {current.analysis.total_row_groups} row groups
            read
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Overlap / Redundancy</div>
          <div
            className={`kpi-value ${current.analysis.overlap_pct > 5 ? 'text-warn' : 'text-good'}`}
          >
            {current.analysis.overlap_pct.toFixed(2)}%
          </div>
          <div className="kpi-sub">{formatBytes(current.analysis.overlap_bytes)} redundant</div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Projected S3 RTT ({simRttMs} ms)</div>
          <div className="kpi-value text-warn">~{projectedRttMs} ms</div>
          <div className="kpi-sub">
            {causalWaves} causal wave(s) · local {current.engine.wall_time_ms} ms
          </div>
        </div>
      </div>

      <div className="slider-bar">
        <strong>What-If S3 / WAN RTT Simulator:</strong>
        <input
          type="range"
          min={0}
          max={250}
          step={5}
          value={simRttMs}
          onChange={(e) => setSimRttMs(Number(e.target.value))}
        />
        <span className="mono text-accent">{simRttMs} ms / RTT</span>
        <span className="muted">
          → Estimated cloud request overhead: <strong className="text-warn">~{projectedRttMs} ms</strong>
        </span>
      </div>

      <nav className="tabs">
        {(
          [
            ['heatmap', '2D Parquet X-Ray'],
            ['bytemap', 'Byte-Offset Map'],
            ['waterfall', 'HTTP Waterfall'],
            ['diff', 'Side-by-Side Diff'],
            ['diagnostics', `Diagnostics (${current.analysis.diagnostics.length})`],
            ['card', 'Share Card Designer'],
          ] as [ViewTab, string][]
        ).map(([id, label]) => (
          <button
            key={id}
            className={`tab-btn ${tab === id ? 'active' : ''}`}
            onClick={() => setTab(id)}
          >
            {label}
          </button>
        ))}
      </nav>

      {tab === 'heatmap' && fileAnalysis && (
        <section className="panel">
          <h2>
            Column × Row-Group Access Matrix — <span className="mono text-accent">{fileAnalysis.file_name}</span>
          </h2>
          {fileAnalysis.columns.map((col) => (
            <div key={col.column_index} className="heatmap-row">
              <div className="mono" title={col.column_name}>
                {col.column_name}
              </div>
              <div
                className="heatmap-cells"
                style={{
                  gridTemplateColumns: `repeat(${Math.max(1, col.row_group_coverage.length)}, minmax(6px, 1fr))`,
                }}
              >
                {col.row_group_coverage.map((pct, rgIdx) => (
                  <div
                    key={rgIdx}
                    className={`heatmap-cell ${
                      selectedCell.col === col.column_index && selectedCell.rg === rgIdx
                        ? 'selected'
                        : ''
                    }`}
                    style={{ background: coverageColor(pct) }}
                    title={`${col.column_name} · RG ${rgIdx}: ${pct}% downloaded`}
                    onClick={() => setSelectedCell({ col: col.column_index, rg: rgIdx })}
                  />
                ))}
              </div>
              <div className="mono muted" style={{ textAlign: 'right' }}>
                {formatBytes(col.bytes_downloaded)} ({col.coverage_pct.toFixed(0)}%)
              </div>
            </div>
          ))}

          {selectedChunk && (
            <div
              style={{
                marginTop: 16,
                padding: 12,
                background: 'var(--surface-2)',
                borderRadius: 8,
                border: '1px solid var(--border)',
                fontSize: 12,
              }}
              className="mono"
            >
              <div>
                <strong>Chunk Inspector:</strong> col=<code>{selectedChunk.column_name}</code> · RG{' '}
                {selectedChunk.row_group} · offsets [{selectedChunk.start_offset}..
                {selectedChunk.end_offset}) ({formatBytes(selectedChunk.compressed_bytes)},{' '}
                {selectedChunk.compression}, {selectedChunk.page_count} page(s))
              </div>
              <div className="muted" style={{ marginTop: 4 }}>
                min={selectedChunk.min_value ?? '-'} · max={selectedChunk.max_value ?? '-'} · nulls=
                {selectedChunk.null_count ?? '-'} · dict={String(selectedChunk.has_dictionary)} ·
                page_idx={String(selectedChunk.has_page_index)} · bloom=
                {String(selectedChunk.has_bloom_filter)}
              </div>
            </div>
          )}
        </section>
      )}

      {tab === 'bytemap' && fileMap && fileAnalysis && (
        <section className="panel">
          <h2>Linear Parquet Byte-Offset Map [0 .. {formatBytes(fileMap.file_size)}]</h2>
          <svg
            viewBox="0 0 1000 110"
            style={{ width: '100%', height: 110, background: '#091122', borderRadius: 8 }}
          >
            {/* File structural layout track */}
            <text x="8" y="18" fill="#94a3b8" fontSize="11">
              Parquet File Layout
            </text>
            {fileMap.regions.slice(0, 600).map((r, i) => {
              const x = (r.start / Math.max(1, fileMap.file_size)) * 984 + 8;
              const w = Math.max(1.2, ((r.end - r.start) / Math.max(1, fileMap.file_size)) * 984);
              return (
                <rect
                  key={i}
                  x={x}
                  y={24}
                  width={w}
                  height={24}
                  fill={regionColor(r.kind)}
                  opacity={0.75}
                >
                  <title>{`${r.kind} [${r.start}..${r.end})`}</title>
                </rect>
              );
            })}
            {/* HTTP Range fetches overlay */}
            <text x="8" y="68" fill="#94a3b8" fontSize="11">
              HTTP Range Requests ({current.requests.length})
            </text>
            {current.requests.flatMap((req) =>
              req.ranges.map((rng, idx) => {
                const x = (rng.start / Math.max(1, fileMap.file_size)) * 984 + 8;
                const w = Math.max(
                  2,
                  ((rng.end - rng.start) / Math.max(1, fileMap.file_size)) * 984,
                );
                return (
                  <rect
                    key={`${req.seq}-${idx}`}
                    x={x}
                    y={74}
                    width={w}
                    height={22}
                    fill="#38bdf8"
                    opacity={0.85}
                  >
                    <title>{`Req #${req.seq} ${req.range_header ?? 'full'} (${formatBytes(req.delivered_bytes)})`}</title>
                  </rect>
                );
              }),
            )}
            {/* Overlapping byte ranges in red */}
            {fileAnalysis.overlapping_segments.map((seg, i) => {
              const x = (seg.start / Math.max(1, fileMap.file_size)) * 984 + 8;
              const w = Math.max(2, ((seg.end - seg.start) / Math.max(1, fileMap.file_size)) * 984);
              return (
                <rect key={`ov-${i}`} x={x} y={74} width={w} height={22} fill="#f87171">
                  <title>{`OVERLAP ${seg.hit_count}x [${seg.start}..${seg.end})`}</title>
                </rect>
              );
            })}
          </svg>
          <div className="mono muted" style={{ fontSize: 12, marginTop: 12 }}>
            Data Pages: {formatBytes(fileAnalysis.category_breakdown.data_page_bytes)} · Dict:{' '}
            {formatBytes(fileAnalysis.category_breakdown.dictionary_bytes)} · Footer:{' '}
            {formatBytes(fileAnalysis.category_breakdown.footer_bytes)} · PageIndex:{' '}
            {formatBytes(fileAnalysis.category_breakdown.page_index_bytes)} · Bloom:{' '}
            {formatBytes(fileAnalysis.category_breakdown.bloom_filter_bytes)}
          </div>
        </section>
      )}

      {tab === 'waterfall' && (
        <section className="panel">
          <h2>HTTP Range Request Waterfall ({current.requests.length} requests)</h2>
          <table className="data-table mono">
            <thead>
              <tr>
                <th>#</th>
                <th>Method</th>
                <th>Status</th>
                <th>Range</th>
                <th>Delivered</th>
                <th>Conn</th>
                <th>Duration</th>
                <th>Timeline</th>
              </tr>
            </thead>
            <tbody>
              {current.requests.slice(0, 150).map((req) => {
                const leftPct = (req.t_start_us / maxWaterfallTime) * 100;
                const widthPct = Math.max(1.2, (Math.max(1, req.duration_us) / maxWaterfallTime) * 100);
                return (
                  <tr key={req.seq}>
                    <td>{req.seq}</td>
                    <td>{req.method}</td>
                    <td className={req.status >= 400 || req.aborted ? 'text-bad' : 'text-good'}>
                      {req.status}
                      {req.aborted ? ' ABORT' : ''}
                    </td>
                    <td>{req.range_header ?? 'full'}</td>
                    <td>{formatBytes(req.delivered_bytes)}</td>
                    <td>#{req.connection_id}</td>
                    <td>{(req.duration_us / 1000).toFixed(2)} ms</td>
                    <td>
                      <div className="waterfall-track">
                        <div
                          className="waterfall-bar"
                          style={{
                            left: `${Math.min(98, leftPct)}%`,
                            width: `${Math.min(100 - leftPct, widthPct)}%`,
                          }}
                        />
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </section>
      )}

      {tab === 'diff' && (
        <section className="panel">
          <h2>Side-by-Side Trace Diff</h2>
          <div className="controls-row" style={{ marginBottom: 14 }}>
            <label>
              Baseline:{' '}
              <select
                className="select-box"
                value={activeIdx}
                onChange={(e) => setActiveIdx(Number(e.target.value))}
              >
                {traces.map((t, i) => (
                  <option key={i} value={i}>
                    {traceLabel(t)}
                  </option>
                ))}
              </select>
            </label>
            <label>
              Candidate:{' '}
              <select
                className="select-box"
                value={compareIdx}
                onChange={(e) => setCompareIdx(Number(e.target.value))}
              >
                {traces.map((t, i) => (
                  <option key={i} value={i}>
                    {traceLabel(t)}
                  </option>
                ))}
              </select>
            </label>
          </div>
          <div className="kpi-grid">
            <div className="kpi-card">
              <div className="kpi-label">Byte Multiplier</div>
              <div className="kpi-value text-accent">
                {current.analysis.total_bytes_downloaded > 0
                  ? `${(compare.analysis.total_bytes_downloaded / current.analysis.total_bytes_downloaded).toFixed(2)}x`
                  : '1.00x'}
              </div>
              <div className="kpi-sub">
                {formatBytes(current.analysis.total_bytes_downloaded)} →{' '}
                {formatBytes(compare.analysis.total_bytes_downloaded)}
              </div>
            </div>
            <div className="kpi-card">
              <div className="kpi-label">HTTP Requests Delta</div>
              <div className="kpi-value">
                {compare.analysis.http_request_count - current.analysis.http_request_count >= 0
                  ? '+'
                  : ''}
                {compare.analysis.http_request_count - current.analysis.http_request_count}
              </div>
              <div className="kpi-sub">
                {current.analysis.http_request_count} → {compare.analysis.http_request_count} reqs
              </div>
            </div>
            <div className="kpi-card">
              <div className="kpi-label">Result Parity</div>
              <div className="kpi-value text-good">
                {current.engine.result_sha256 && compare.engine.result_sha256
                  ? current.engine.result_sha256 === compare.engine.result_sha256
                    ? 'IDENTICAL'
                    : 'MISMATCH'
                  : 'N/A'}
              </div>
              <div className="kpi-sub">Canonical SHA-256 verification</div>
            </div>
          </div>
        </section>
      )}

      {tab === 'diagnostics' && (
        <section className="panel">
          <h2>Automated Parquet I/O Diagnostics</h2>
          {current.analysis.diagnostics.length === 0 ? (
            <p className="text-good">No I/O pathologies detected on this trace.</p>
          ) : (
            current.analysis.diagnostics.map((d, i) => (
              <div key={i} className={`diag-card ${d.severity}`}>
                <div className="mono" style={{ fontWeight: 700, fontSize: 13 }}>
                  [{d.severity.toUpperCase()}] {d.code} — {d.title}
                </div>
                <div style={{ fontSize: 13, marginTop: 4 }}>{d.detail}</div>
                <div className="text-good" style={{ fontSize: 12, marginTop: 6 }}>
                  Remediation: {d.remediation}
                </div>
              </div>
            ))
          )}
        </section>
      )}

      {tab === 'card' && (
        <section className="panel">
          <div className="controls-row" style={{ justifyContent: 'space-between', marginBottom: 14 }}>
            <h2 style={{ margin: 0 }}>Shareable Benchmark Card Designer</h2>
            <div className="controls-row">
              <button
                className={`btn ${cardTheme === 'dark' ? 'btn-primary' : ''}`}
                onClick={() => setCardTheme('dark')}
              >
                Dark Theme
              </button>
              <button
                className={`btn ${cardTheme === 'light' ? 'btn-primary' : ''}`}
                onClick={() => setCardTheme('light')}
              >
                Light Theme
              </button>
              <button className="btn" onClick={handleDownloadSvg}>
                Download SVG
              </button>
              <button
                className="btn btn-primary"
                onClick={() => downloadPng2x(svgMarkup, `parqscope-${current.trace_id}@2x.png`)}
              >
                Download 2x Retina PNG
              </button>
            </div>
          </div>
          <div dangerouslySetInnerHTML={{ __html: svgMarkup }} />
        </section>
      )}

      {toast && <div className="toast">{toast}</div>}
    </div>
  );
}
