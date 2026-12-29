import React, { useEffect, useMemo, useState } from 'react';
import type { ColumnAccessSummary, TraceReport } from './types';
import { SAMPLE_TRACES } from './lib/sampleTraces';
import {
  CLOUD_TIERS,
  computeMonthlyCloudCost,
  coverageColor,
  formatBytes,
  formatSignedBytes,
  formatUsd,
  regionColor,
  traceLabel,
} from './lib/format';
import { buildShareSvg, decodeShareHash, downloadPng2x, encodeShareHash } from './lib/shareCard';

type ViewTab = 'heatmap' | 'bytemap' | 'waterfall' | 'diff' | 'diagnostics' | 'card';

const ORDERED_TABS: readonly ViewTab[] = [
  'heatmap',
  'bytemap',
  'waterfall',
  'diff',
  'diagnostics',
  'card',
];

const WATERFALL_PAGE_SIZE = 150;
const QPD_PRESETS = [1_000, 10_000, 50_000, 100_000] as const;

function readCsrfToken(): string {
  const meta = document.querySelector('meta[name="parqscope-token"]');
  const val = meta?.getAttribute('content') ?? '';
  return val === '__PARQSCOPE_TOKEN__' ? '' : val;
}

function traceCausalWaves(report: TraceReport): number {
  if (typeof report.analysis.serial_waves === 'number' && report.analysis.serial_waves > 0) {
    return report.analysis.serial_waves;
  }
  const conc = Math.max(1, report.analysis.files[0]?.max_concurrency ?? 1);
  return Math.ceil(report.analysis.http_request_count / conc);
}

function isEditableElement(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  const tag = target.tagName;
  return (
    tag === 'INPUT' ||
    tag === 'TEXTAREA' ||
    tag === 'SELECT' ||
    target.isContentEditable
  );
}

interface DiffColumnComparison {
  columnName: string;
  baseBytes: number;
  candBytes: number;
  deltaBytes: number;
  baseCoverage: number[];
  candCoverage: number[];
}

export function App() {
  const [traces, setTraces] = useState<TraceReport[]>(SAMPLE_TRACES);
  const [activeIdx, setActiveIdx] = useState(0);
  const [activeFileIdx, setActiveFileIdx] = useState(0);
  const [compareIdx, setCompareIdx] = useState(Math.min(5, SAMPLE_TRACES.length - 1));
  const [tab, setTab] = useState<ViewTab>('heatmap');
  const [selectedCell, setSelectedCell] = useState<{ col: number; rg: number }>({ col: 1, rg: 4 });
  const [simRttMs, setSimRttMs] = useState(20);
  const [simQueriesPerDay, setSimQueriesPerDay] = useState(10_000);
  const [showAllRequests, setShowAllRequests] = useState(false);
  const [waterfallActiveFileOnly, setWaterfallActiveFileOnly] = useState(false);
  const [showShortcuts, setShowShortcuts] = useState(false);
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

  const causalWaves = useMemo(() => traceCausalWaves(current), [current]);
  const compareCausalWaves = useMemo(() => traceCausalWaves(compare), [compare]);
  const projectedRttMs = useMemo(() => causalWaves * simRttMs, [causalWaves, simRttMs]);

  const selectedChunk = useMemo(() => {
    if (!fileMap) return undefined;
    return fileMap.chunks.find(
      (c) => c.column_index === selectedCell.col && c.row_group === selectedCell.rg,
    );
  }, [fileMap, selectedCell]);

  // Scope Byte-Map HTTP range overlays strictly to activeFile when multi-file
  const scopedByteMapRequests = useMemo(() => {
    if (!fileMap || current.files.length <= 1) return current.requests;
    const normalizedTarget = fileMap.file_name.replace(/^\/+/, '');
    return current.requests.filter(
      (req) =>
        req.path === fileMap.file_name || req.path.replace(/^\/+/, '') === normalizedTarget,
    );
  }, [current, fileMap]);

  const waterfallRequests = useMemo(() => {
    if (waterfallActiveFileOnly && current.files.length > 1) {
      return scopedByteMapRequests;
    }
    return current.requests;
  }, [waterfallActiveFileOnly, current, scopedByteMapRequests]);

  const displayedWaterfallRequests = useMemo(() => {
    if (showAllRequests || waterfallRequests.length <= WATERFALL_PAGE_SIZE) {
      return waterfallRequests;
    }
    return waterfallRequests.slice(0, WATERFALL_PAGE_SIZE);
  }, [showAllRequests, waterfallRequests]);

  const maxWaterfallTime = useMemo(() => {
    return Math.max(
      1,
      ...waterfallRequests.map((r) => r.t_start_us + Math.max(1, r.duration_us)),
    );
  }, [waterfallRequests]);

  // Ranked traces for Diff tab overview
  const rankedTraces = useMemo(() => {
    return traces
      .map((report, index) => ({ report, index }))
      .sort(
        (a, b) =>
          a.report.analysis.total_bytes_downloaded - b.report.analysis.total_bytes_downloaded ||
          a.report.analysis.http_request_count - b.report.analysis.http_request_count ||
          a.index - b.index,
      );
  }, [traces]);

  const overallSpread = useMemo(() => {
    if (rankedTraces.length < 2) return 1;
    const best = rankedTraces[0].report.analysis.total_bytes_downloaded;
    const worst = rankedTraces[rankedTraces.length - 1].report.analysis.total_bytes_downloaded;
    return best > 0 ? worst / best : 1;
  }, [rankedTraces]);

  // Per-column Row-Group X-Ray bitmap comparison for Diff tab
  const diffColumnComparisons = useMemo<DiffColumnComparison[]>(() => {
    const baseFile = current.analysis.files[clampedFileIdx] ?? current.analysis.files[0];
    const candFile =
      (baseFile
        ? compare.analysis.files.find((f) => f.file_name === baseFile.file_name)
        : undefined) ?? compare.analysis.files[0];

    const baseMap = new Map<string, ColumnAccessSummary>();
    const candMap = new Map<string, ColumnAccessSummary>();
    const orderedNames: string[] = [];

    for (const col of baseFile?.columns ?? []) {
      baseMap.set(col.column_name, col);
      orderedNames.push(col.column_name);
    }
    for (const col of candFile?.columns ?? []) {
      candMap.set(col.column_name, col);
      if (!baseMap.has(col.column_name)) {
        orderedNames.push(col.column_name);
      }
    }

    const fallbackRgLen = Math.max(
      1,
      baseFile?.total_row_groups ?? candFile?.total_row_groups ?? 32,
    );

    return orderedNames.map((columnName) => {
      const b = baseMap.get(columnName);
      const c = candMap.get(columnName);
      const rgLen = Math.max(
        b?.row_group_coverage.length ?? 0,
        c?.row_group_coverage.length ?? 0,
        fallbackRgLen,
      );
      const baseCoverage =
        b?.row_group_coverage ?? Array.from({ length: rgLen }, () => 0);
      const candCoverage =
        c?.row_group_coverage ?? Array.from({ length: rgLen }, () => 0);
      const baseBytes = b?.bytes_downloaded ?? 0;
      const candBytes = c?.bytes_downloaded ?? 0;
      return {
        columnName,
        baseBytes,
        candBytes,
        deltaBytes: candBytes - baseBytes,
        baseCoverage,
        candCoverage,
      };
    });
  }, [current, compare, clampedFileIdx]);

  // Interactive Cloud Egress Cost & Savings projections
  const cloudCostRows = useMemo(() => {
    const baseBytes = current.analysis.total_bytes_downloaded;
    const baseReqs = current.analysis.http_request_count;
    const candBytes = compare.analysis.total_bytes_downloaded;
    const candReqs = compare.analysis.http_request_count;

    return CLOUD_TIERS.map((tier) => {
      const baseMonthly = computeMonthlyCloudCost(baseBytes, baseReqs, simQueriesPerDay, tier);
      const candMonthly = computeMonthlyCloudCost(candBytes, candReqs, simQueriesPerDay, tier);
      const monthlySavings = baseMonthly - candMonthly;
      const annualSavings = monthlySavings * 12;
      return {
        tier,
        baseMonthly,
        candMonthly,
        monthlySavings,
        annualSavings,
      };
    });
  }, [current, compare, simQueriesPerDay]);

  const svgMarkup = useMemo(() => buildShareSvg(traces, cardTheme), [traces, cardTheme]);

  // Global keyboard navigation
  useEffect(() => {
    function onKeyDown(e: KeyboardEvent) {
      if (e.metaKey || e.ctrlKey || e.altKey) return;

      if (e.key === 'Escape' && showShortcuts) {
        e.preventDefault();
        setShowShortcuts(false);
        return;
      }

      if (isEditableElement(e.target)) return;

      if (e.key === '?') {
        e.preventDefault();
        setShowShortcuts((prev) => !prev);
        return;
      }

      if (showShortcuts) return;

      if (e.key >= '1' && e.key <= '6') {
        const nextTab = ORDERED_TABS[Number(e.key) - 1];
        if (nextTab) {
          e.preventDefault();
          setTab(nextTab);
        }
        return;
      }

      if (e.key === '[' || e.key === ']') {
        if (traces.length > 1) {
          e.preventDefault();
          const delta = e.key === ']' ? 1 : -1;
          setActiveIdx((prev) => (prev + delta + traces.length) % traces.length);
          setActiveFileIdx(0);
          setShowAllRequests(false);
        }
        return;
      }

      if (tab === 'heatmap' && fileAnalysis && fileAnalysis.columns.length > 0) {
        const maxCol = fileAnalysis.columns.length - 1;
        const maxRg = Math.max(
          0,
          (fileAnalysis.columns[Math.min(selectedCell.col, maxCol)]?.row_group_coverage.length ??
            fileAnalysis.total_row_groups) - 1,
        );
        if (e.key === 'ArrowDown' || e.key === 'j') {
          e.preventDefault();
          setSelectedCell((prev) => ({
            col: Math.min(maxCol, prev.col + 1),
            rg: Math.min(maxRg, prev.rg),
          }));
        } else if (e.key === 'ArrowUp' || e.key === 'k') {
          e.preventDefault();
          setSelectedCell((prev) => ({
            col: Math.max(0, prev.col - 1),
            rg: Math.min(maxRg, prev.rg),
          }));
        } else if (e.key === 'ArrowRight' || e.key === 'l') {
          e.preventDefault();
          setSelectedCell((prev) => ({
            col: Math.min(maxCol, prev.col),
            rg: Math.min(maxRg, prev.rg + 1),
          }));
        } else if (e.key === 'ArrowLeft' || e.key === 'h') {
          e.preventDefault();
          setSelectedCell((prev) => ({
            col: Math.min(maxCol, prev.col),
            rg: Math.max(0, prev.rg - 1),
          }));
        }
      }
    }

    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [tab, traces.length, fileAnalysis, selectedCell.col, showShortcuts]);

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
        setActiveFileIdx(0);
        setCompareIdx(Math.min(1, data.traces.length - 1));
        setShowAllRequests(false);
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
      setActiveFileIdx(0);
      setShowAllRequests(false);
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
          setActiveFileIdx(0);
          setCompareIdx(Math.min(1, list.length - 1));
          setShowAllRequests(false);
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

  function handleCompareWorstVsBest() {
    if (rankedTraces.length < 2) return;
    const best = rankedTraces[0].index;
    const worst = rankedTraces[rankedTraces.length - 1].index;
    setActiveIdx(worst);
    setCompareIdx(best);
    setActiveFileIdx(0);
  }

  function handleSwapDiffPair() {
    const prevBase = activeIdx;
    const prevCand = compareIdx;
    setActiveIdx(prevCand);
    setCompareIdx(prevBase);
    setActiveFileIdx(0);
  }

  const diffBaseBytes = current.analysis.total_bytes_downloaded;
  const diffCandBytes = compare.analysis.total_bytes_downloaded;
  const diffBytesDelta = diffCandBytes - diffBaseBytes;
  const diffByteRatio = diffBaseBytes > 0 ? diffCandBytes / diffBaseBytes : 1;
  const diffSavingsFactor =
    diffCandBytes > 0 && diffBaseBytes > diffCandBytes
      ? diffBaseBytes / diffCandBytes
      : diffBaseBytes > 0 && diffCandBytes > diffBaseBytes
        ? diffCandBytes / diffBaseBytes
        : 1;
  const diffReqsDelta = compare.analysis.http_request_count - current.analysis.http_request_count;
  const diffPruningDelta =
    compare.analysis.row_group_pruning_pct - current.analysis.row_group_pruning_pct;
  const s3InternetRow = cloudCostRows[0];

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <span className="brand-mark" aria-hidden="true">
            <i />
            <i />
            <i />
          </span>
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
          <button
            className="btn"
            title="Keyboard shortcuts (?)"
            onClick={() => setShowShortcuts((prev) => !prev)}
          >
            <span className="mono">?</span> Shortcuts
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
          <code className="mono">parqscope --json</code> file client-side (zero upload) · Press{' '}
          <span className="kbd">?</span> for shortcuts:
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
              setShowAllRequests(false);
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

      {lakehouse &&
        (lakehouse.metadata_request_count > 0 || lakehouse.delete_file_request_count > 0) && (
          <div
            className="panel"
            style={{
              marginBottom: '12px',
              padding: '12px 16px',
              borderLeft: '3px solid var(--accent)',
            }}
          >
            <div
              style={{
                display: 'flex',
                justifyContent: 'space-between',
                flexWrap: 'wrap',
                gap: '8px',
              }}
            >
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
              flexWrap: 'wrap',
              gap: '8px',
              marginBottom: '8px',
              fontSize: '0.85rem',
            }}
          >
            <strong>Multi-File Dataset ({current.analysis.files.length} Parquet files)</strong>
            <span className="muted">
              {current.analysis.files.filter((f) => f.http_request_count > 0).length} /{' '}
              {current.analysis.files.length} files touched — click a file to inspect its heatmap &amp;
              byte-map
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
          → Estimated cloud request overhead:{' '}
          <strong className="text-warn">~{projectedRttMs} ms</strong>
        </span>
      </div>

      <nav className="tabs" aria-label="Studio views">
        {(
          [
            ['heatmap', '2D Parquet X-Ray', '1'],
            ['bytemap', 'Byte-Offset Map', '2'],
            ['waterfall', 'HTTP Waterfall', '3'],
            ['diff', 'Side-by-Side Diff', '4'],
            ['diagnostics', `Diagnostics (${current.analysis.diagnostics.length})`, '5'],
            ['card', 'Share Card Designer', '6'],
          ] as [ViewTab, string, string][]
        ).map(([id, label, keyHint]) => (
          <button
            key={id}
            className={`tab-btn ${tab === id ? 'active' : ''}`}
            onClick={() => setTab(id)}
          >
            <span className="tab-key">{keyHint}</span>
            {label}
          </button>
        ))}
      </nav>

      {tab === 'heatmap' && fileAnalysis && (
        <section className="panel">
          <h2>
            Column × Row-Group Access Matrix —{' '}
            <span className="mono text-accent">{fileAnalysis.file_name}</span>
          </h2>
          <div className="heatmap-scroll">
            {fileAnalysis.columns.map((col) => (
              <div key={col.column_index} className="heatmap-row">
                <div className="mono heatmap-col-name" title={col.column_name}>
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
                <div className="mono muted" style={{ textAlign: 'right', fontSize: 12 }}>
                  {formatBytes(col.bytes_downloaded)} ({col.coverage_pct.toFixed(0)}%)
                </div>
              </div>
            ))}
          </div>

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
          <h2>
            Linear Parquet Byte-Offset Map —{' '}
            <span className="mono text-accent">{fileMap.file_name}</span> [0 ..{' '}
            {formatBytes(fileMap.file_size)}]
          </h2>
          <div className="card-preview">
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
                const w = Math.max(
                  1.2,
                  ((r.end - r.start) / Math.max(1, fileMap.file_size)) * 984,
                );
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
              {/* Scoped HTTP Range fetches overlay */}
              <text x="8" y="68" fill="#94a3b8" fontSize="11">
                HTTP Range Requests ({scopedByteMapRequests.length}
                {current.files.length > 1 ? ` scoped to ${fileMap.file_name}` : ''})
              </text>
              {scopedByteMapRequests.flatMap((req) =>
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
                const w = Math.max(
                  2,
                  ((seg.end - seg.start) / Math.max(1, fileMap.file_size)) * 984,
                );
                return (
                  <rect key={`ov-${i}`} x={x} y={74} width={w} height={22} fill="#f87171">
                    <title>{`OVERLAP ${seg.hit_count}x [${seg.start}..${seg.end})`}</title>
                  </rect>
                );
              })}
            </svg>
          </div>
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
          <div
            className="controls-row"
            style={{ justifyContent: 'space-between', marginBottom: 12 }}
          >
            <h2 style={{ margin: 0 }}>
              HTTP Range Request Waterfall ({waterfallRequests.length} requests)
            </h2>
            <div className="controls-row">
              {current.files.length > 1 && fileMap && (
                <button
                  className={`btn btn-sm ${waterfallActiveFileOnly ? 'btn-primary' : ''}`}
                  onClick={() => {
                    setWaterfallActiveFileOnly((prev) => !prev);
                    setShowAllRequests(false);
                  }}
                >
                  {waterfallActiveFileOnly
                    ? `Active file: ${fileMap.file_name} (${scopedByteMapRequests.length})`
                    : `All files (${current.requests.length})`}
                </button>
              )}
              {waterfallRequests.length > WATERFALL_PAGE_SIZE && (
                <button
                  className={`btn btn-sm ${showAllRequests ? 'btn-primary' : ''}`}
                  onClick={() => setShowAllRequests((prev) => !prev)}
                >
                  {showAllRequests
                    ? `Show first ${WATERFALL_PAGE_SIZE} requests`
                    : `Show all ${waterfallRequests.length} requests`}
                </button>
              )}
            </div>
          </div>

          <div className="table-scroll">
            <table className="data-table mono">
              <thead>
                <tr>
                  <th>#</th>
                  <th>Method</th>
                  <th>Status</th>
                  {current.files.length > 1 && <th>Path</th>}
                  <th>Range</th>
                  <th>Delivered</th>
                  <th>Conn</th>
                  <th>Duration</th>
                  <th>Timeline</th>
                </tr>
              </thead>
              <tbody>
                {displayedWaterfallRequests.map((req) => {
                  const leftPct = (req.t_start_us / maxWaterfallTime) * 100;
                  const widthPct = Math.max(
                    1.2,
                    (Math.max(1, req.duration_us) / maxWaterfallTime) * 100,
                  );
                  return (
                    <tr key={req.seq}>
                      <td>{req.seq}</td>
                      <td>{req.method}</td>
                      <td className={req.status >= 400 || req.aborted ? 'text-bad' : 'text-good'}>
                        {req.status}
                        {req.aborted ? ' ABORT' : ''}
                      </td>
                      {current.files.length > 1 && <td className="muted">{req.path}</td>}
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
          </div>

          {waterfallRequests.length > WATERFALL_PAGE_SIZE && (
            <div className="waterfall-footer">
              <span className="muted mono">
                Showing {displayedWaterfallRequests.length} of {waterfallRequests.length} HTTP
                requests
              </span>
              <button
                className="btn btn-sm"
                onClick={() => setShowAllRequests((prev) => !prev)}
              >
                {showAllRequests
                  ? `Collapse to first ${WATERFALL_PAGE_SIZE}`
                  : `Show all ${waterfallRequests.length} requests`}
              </button>
            </div>
          )}
        </section>
      )}

      {tab === 'diff' && (
        <section className="panel">
          <div
            className="controls-row"
            style={{ justifyContent: 'space-between', marginBottom: 14 }}
          >
            <h2 style={{ margin: 0 }}>Side-by-Side Trace Diff &amp; Cloud Egress Simulator</h2>
            <div className="controls-row">
              {rankedTraces.length >= 2 && (
                <button className="btn btn-sm btn-primary" onClick={handleCompareWorstVsBest}>
                  Compare Worst → Best ({overallSpread.toFixed(1)}×)
                </button>
              )}
              <button className="btn btn-sm" onClick={handleSwapDiffPair}>
                Swap Base ↔ Cand
              </button>
            </div>
          </div>

          {rankedTraces.length >= 2 && (
            <div className="ranking-strip">
              <span className="badge badge-good">{overallSpread.toFixed(1)}× SPREAD</span>
              {rankedTraces.map(({ report, index }, rank) => (
                <span
                  key={`${report.trace_id}-${index}`}
                  className={`ranking-chip ${rank === 0 ? 'best' : ''}`}
                >
                  <span className={rank === 0 ? 'text-good' : 'muted'}>#{rank + 1}</span>
                  <span>{traceLabel(report)}</span>
                  <span className={rank === 0 ? 'text-good' : 'text-accent'}>
                    {formatBytes(report.analysis.total_bytes_downloaded)}
                  </span>
                </span>
              ))}
            </div>
          )}

          <div className="controls-row" style={{ marginBottom: 16 }}>
            <label>
              <span className="badge badge-mauve" style={{ marginRight: 6 }}>
                BASE
              </span>
              <select
                className="select-box"
                value={activeIdx}
                onChange={(e) => {
                  setActiveIdx(Number(e.target.value));
                  setActiveFileIdx(0);
                }}
              >
                {traces.map((t, i) => (
                  <option key={i} value={i}>
                    {traceLabel(t)} ({formatBytes(t.analysis.total_bytes_downloaded)})
                  </option>
                ))}
              </select>
            </label>
            <label>
              <span className="badge" style={{ marginRight: 6 }}>
                CAND
              </span>
              <select
                className="select-box"
                value={compareIdx}
                onChange={(e) => setCompareIdx(Number(e.target.value))}
              >
                {traces.map((t, i) => (
                  <option key={i} value={i}>
                    {traceLabel(t)} ({formatBytes(t.analysis.total_bytes_downloaded)})
                  </option>
                ))}
              </select>
            </label>
          </div>

          <div className="kpi-grid">
            <div className="kpi-card">
              <div className="kpi-label">Downloaded Multiplier</div>
              <div
                className={`kpi-value ${
                  diffBytesDelta < 0
                    ? 'text-good'
                    : diffBytesDelta > 0
                      ? 'text-bad'
                      : 'text-accent'
                }`}
              >
                {diffBytesDelta < 0
                  ? `${diffSavingsFactor.toFixed(1)}× less`
                  : diffBytesDelta > 0
                    ? `${diffByteRatio.toFixed(1)}× more`
                    : '1.00×'}
              </div>
              <div className="kpi-sub mono">
                {formatBytes(diffBaseBytes)} → {formatBytes(diffCandBytes)} (
                {formatSignedBytes(diffBytesDelta)})
              </div>
            </div>
            <div className="kpi-card">
              <div className="kpi-label">HTTP Requests &amp; Waves</div>
              <div
                className={`kpi-value ${
                  diffReqsDelta < 0 ? 'text-good' : diffReqsDelta > 0 ? 'text-bad' : ''
                }`}
              >
                {diffReqsDelta > 0 ? `+${diffReqsDelta}` : diffReqsDelta} reqs
              </div>
              <div className="kpi-sub mono">
                {current.analysis.http_request_count} → {compare.analysis.http_request_count} reqs ·{' '}
                {causalWaves}w → {compareCausalWaves}w
              </div>
            </div>
            <div className="kpi-card">
              <div className="kpi-label">Row-Group Pruning Delta</div>
              <div
                className={`kpi-value ${
                  diffPruningDelta > 0
                    ? 'text-good'
                    : diffPruningDelta < 0
                      ? 'text-bad'
                      : 'muted'
                }`}
              >
                {diffPruningDelta > 0 ? '+' : ''}
                {diffPruningDelta.toFixed(1)} pp
              </div>
              <div className="kpi-sub mono">
                {current.analysis.row_group_pruning_pct.toFixed(1)}% →{' '}
                {compare.analysis.row_group_pruning_pct.toFixed(1)}% pruned
              </div>
            </div>
            <div className="kpi-card">
              <div className="kpi-label">Result Parity</div>
              <div
                className={`kpi-value ${
                  current.engine.result_sha256 && compare.engine.result_sha256
                    ? current.engine.result_sha256 === compare.engine.result_sha256
                      ? 'text-good'
                      : 'text-bad'
                    : 'muted'
                }`}
              >
                {current.engine.result_sha256 && compare.engine.result_sha256
                  ? current.engine.result_sha256 === compare.engine.result_sha256
                    ? 'IDENTICAL'
                    : 'MISMATCH'
                  : 'N/A'}
              </div>
              <div className="kpi-sub">Canonical SHA-256 verification</div>
            </div>
          </div>

          <h3>Per-Column Row-Group X-Ray Comparison</h3>
          <div className="heatmap-scroll">
            <div className="diff-col-list">
              {diffColumnComparisons.map((col) => {
                const untouched = col.baseBytes === 0 && col.candBytes === 0;
                const colFactor =
                  col.baseBytes > 0 && col.candBytes > 0
                    ? col.baseBytes >= col.candBytes
                      ? col.baseBytes / col.candBytes
                      : col.candBytes / col.baseBytes
                    : 1;
                const deltaClass =
                  col.deltaBytes < 0
                    ? 'badge badge-good'
                    : col.deltaBytes > 0
                      ? 'badge badge-bad'
                      : 'badge';
                const rgCols = Math.max(
                  1,
                  col.baseCoverage.length,
                  col.candCoverage.length,
                );
                return (
                  <div
                    key={col.columnName}
                    className={`diff-col-card ${untouched ? 'untouched' : ''}`}
                  >
                    <div className="diff-col-head">
                      <span className="mono" style={{ fontWeight: 700 }}>
                        {col.columnName}
                      </span>
                      <div className="controls-row">
                        {colFactor >= 1.25 && (
                          <span className="badge">
                            {colFactor.toFixed(1)}×{' '}
                            {col.candBytes < col.baseBytes ? 'smaller' : 'larger'}
                          </span>
                        )}
                        <span className={deltaClass}>{formatSignedBytes(col.deltaBytes)}</span>
                      </div>
                    </div>

                    <div className="diff-track">
                      <span className="diff-track-tag base" title={traceLabel(current)}>
                        BASE
                      </span>
                      <div
                        className="heatmap-cells"
                        style={{
                          gridTemplateColumns: `repeat(${rgCols}, minmax(5px, 1fr))`,
                        }}
                      >
                        {col.baseCoverage.map((pct, rgIdx) => (
                          <div
                            key={rgIdx}
                            className="diff-cell"
                            style={{ background: coverageColor(pct) }}
                            title={`${col.columnName} · RG ${rgIdx} (${traceLabel(current)}): ${pct}%`}
                          />
                        ))}
                      </div>
                      <span className="mono muted" style={{ textAlign: 'right', fontSize: 11.5 }}>
                        {formatBytes(col.baseBytes)}
                      </span>
                    </div>

                    <div className="diff-track">
                      <span className="diff-track-tag cand" title={traceLabel(compare)}>
                        CAND
                      </span>
                      <div
                        className="heatmap-cells"
                        style={{
                          gridTemplateColumns: `repeat(${rgCols}, minmax(5px, 1fr))`,
                        }}
                      >
                        {col.candCoverage.map((pct, rgIdx) => (
                          <div
                            key={rgIdx}
                            className="diff-cell"
                            style={{ background: coverageColor(pct) }}
                            title={`${col.columnName} · RG ${rgIdx} (${traceLabel(compare)}): ${pct}%`}
                          />
                        ))}
                      </div>
                      <span
                        className={`mono ${
                          col.deltaBytes < 0
                            ? 'text-good'
                            : col.deltaBytes > 0
                              ? 'text-bad'
                              : 'muted'
                        }`}
                        style={{ textAlign: 'right', fontSize: 11.5, fontWeight: 600 }}
                      >
                        {formatBytes(col.candBytes)}
                      </span>
                    </div>
                  </div>
                );
              })}
            </div>
          </div>

          <div className="egress-sim">
            <div className="egress-sim-header">
              <div>
                <h3 style={{ margin: 0 }}>Interactive Cloud Egress Cost &amp; Savings Simulator</h3>
                <div className="muted" style={{ fontSize: 12, marginTop: 2 }}>
                  Comparing <strong>{traceLabel(current)}</strong> (Base) vs{' '}
                  <strong>{traceLabel(compare)}</strong> (Cand) across 30-day monthly &amp; annual
                  workload volume
                </div>
              </div>
              {s3InternetRow && (
                <span
                  className={`badge ${
                    s3InternetRow.monthlySavings > 0.005
                      ? 'badge-good'
                      : s3InternetRow.monthlySavings < -0.005
                        ? 'badge-bad'
                        : ''
                  }`}
                >
                  AWS S3 Internet:{' '}
                  {s3InternetRow.monthlySavings >= 0
                    ? `Save ${formatUsd(s3InternetRow.annualSavings)}/yr`
                    : `+${formatUsd(Math.abs(s3InternetRow.annualSavings))}/yr`}
                </span>
              )}
            </div>

            <div className="egress-slider-row">
              <strong style={{ whiteSpace: 'nowrap' }}>Queries / day:</strong>
              <input
                type="range"
                min={100}
                max={100_000}
                step={100}
                value={simQueriesPerDay}
                aria-label="Queries per day"
                onChange={(e) => setSimQueriesPerDay(Number(e.target.value))}
              />
              <span className="mono text-accent" style={{ fontWeight: 700, minWidth: 110 }}>
                {simQueriesPerDay.toLocaleString('en-US')} q/day
              </span>
              <span className="mono muted" style={{ fontSize: 12 }}>
                ({(simQueriesPerDay * 30).toLocaleString('en-US')}/mo)
              </span>
              <div className="controls-row">
                {QPD_PRESETS.map((preset) => (
                  <button
                    key={preset}
                    type="button"
                    className={`btn btn-sm ${simQueriesPerDay === preset ? 'btn-primary' : ''}`}
                    onClick={() => setSimQueriesPerDay(preset)}
                  >
                    {preset >= 1000 ? `${preset / 1000}k` : preset}
                  </button>
                ))}
              </div>
            </div>

            <div className="table-scroll">
              <table className="data-table mono">
                <thead>
                  <tr>
                    <th>Cloud Tier</th>
                    <th>Pricing Model</th>
                    <th>Baseline / mo</th>
                    <th>Candidate / mo</th>
                    <th>Monthly Savings</th>
                    <th>Annual Savings</th>
                  </tr>
                </thead>
                <tbody>
                  {cloudCostRows.map(({ tier, baseMonthly, candMonthly, monthlySavings, annualSavings }) => {
                    const isSaving = monthlySavings > 0.005;
                    const isRegression = monthlySavings < -0.005;
                    const deltaClass = isSaving
                      ? 'text-good'
                      : isRegression
                        ? 'text-bad'
                        : 'muted';
                    return (
                      <tr
                        key={tier.id}
                        className={tier.id === 's3-internet' ? 'highlight-row' : undefined}
                      >
                        <td style={{ fontWeight: 700, fontFamily: 'var(--font-sans)' }}>
                          {tier.name}
                        </td>
                        <td className="muted">{tier.rateLabel}</td>
                        <td>{formatUsd(baseMonthly)}</td>
                        <td>{formatUsd(candMonthly)}</td>
                        <td className={deltaClass} style={{ fontWeight: 700 }}>
                          {isSaving
                            ? `Save ${formatUsd(monthlySavings)}/mo`
                            : isRegression
                              ? `+${formatUsd(Math.abs(monthlySavings))}/mo`
                              : '$0.00/mo'}
                        </td>
                        <td className={deltaClass} style={{ fontWeight: 700 }}>
                          {isSaving
                            ? `Save ${formatUsd(annualSavings)}/yr`
                            : isRegression
                              ? `+${formatUsd(Math.abs(annualSavings))}/yr`
                              : '$0.00/yr'}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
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
          <div
            className="controls-row"
            style={{ justifyContent: 'space-between', marginBottom: 14 }}
          >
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
          <div className="card-preview" dangerouslySetInnerHTML={{ __html: svgMarkup }} />
        </section>
      )}

      {showShortcuts && (
        <div
          className="modal-backdrop"
          role="dialog"
          aria-modal="true"
          aria-label="Keyboard shortcuts"
          onClick={() => setShowShortcuts(false)}
        >
          <div className="shortcuts-modal" onClick={(e) => e.stopPropagation()}>
            <div className="shortcuts-header">
              <h3>Keyboard Shortcuts</h3>
              <button className="btn btn-sm" onClick={() => setShowShortcuts(false)}>
                Close <span className="kbd">Esc</span>
              </button>
            </div>
            <div className="shortcuts-list">
              <div className="shortcut-row">
                <span>Switch view tabs (Heatmap → Share Card)</span>
                <span className="shortcut-keys">
                  <span className="kbd">1</span>–<span className="kbd">6</span>
                </span>
              </div>
              <div className="shortcut-row">
                <span>Cycle active trace pill</span>
                <span className="shortcut-keys">
                  <span className="kbd">[</span>
                  <span className="kbd">]</span>
                </span>
              </div>
              <div className="shortcut-row">
                <span>Navigate Heatmap cells (when on Heatmap tab)</span>
                <span className="shortcut-keys">
                  <span className="kbd">↑</span>
                  <span className="kbd">↓</span>
                  <span className="kbd">←</span>
                  <span className="kbd">→</span>
                  <span className="muted">or</span>
                  <span className="kbd">h</span>
                  <span className="kbd">j</span>
                  <span className="kbd">k</span>
                  <span className="kbd">l</span>
                </span>
              </div>
              <div className="shortcut-row">
                <span>Toggle this shortcuts overlay</span>
                <span className="shortcut-keys">
                  <span className="kbd">?</span>
                </span>
              </div>
              <div className="shortcut-row">
                <span>Close modal overlay</span>
                <span className="shortcut-keys">
                  <span className="kbd">Esc</span>
                </span>
              </div>
            </div>
          </div>
        </div>
      )}

      {toast && <div className="toast">{toast}</div>}
    </div>
  );
}
