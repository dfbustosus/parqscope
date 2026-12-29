import type { TraceReport } from '../types';
import { coverageColor, formatBytes, traceLabel } from './format';

function esc(s: string): string {
  return s
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

export function buildShareSvg(reports: TraceReport[], theme: 'dark' | 'light'): string {
  if (reports.length === 0) return '';
  const dark = theme === 'dark';
  const bg = dark ? '#080d19' : '#ffffff';
  const panel = dark ? '#0f172a' : '#f8fafc';
  const panelAlt = dark ? '#131f38' : '#f1f5f9';
  const border = dark ? '#1e2d4a' : '#cbd5e1';
  const text = dark ? '#f8fafc' : '#0f172a';
  const muted = dark ? '#94a3b8' : '#475569';
  const accent = dark ? '#38bdf8' : '#0284c7';
  const good = dark ? '#34d399' : '#059669';
  const warn = dark ? '#fbbf24' : '#d97706';
  const bad = dark ? '#f87171' : '#dc2626';

  const width = 960;
  const rowH = 38;
  const rows = reports.length;
  const panelY = 178;
  const panelH = 74 + rows * rowH;
  const breakdownY = panelY + panelH + 14;
  const height = breakdownY + 74;

  const best = reports.reduce((a, b) =>
    a.analysis.total_bytes_downloaded <= b.analysis.total_bytes_downloaded ? a : b,
  );
  const worst = reports.reduce((a, b) =>
    a.analysis.total_bytes_downloaded >= b.analysis.total_bytes_downloaded ? a : b,
  );
  const ratio =
    best.analysis.total_bytes_downloaded > 0
      ? worst.analysis.total_bytes_downloaded / best.analysis.total_bytes_downloaded
      : 1;

  const firstFile = reports[0].files[0];
  const fileMeta = firstFile
    ? `${firstFile.num_rows.toLocaleString('en-US')} rows · ${firstFile.num_row_groups} row groups · ${formatBytes(firstFile.file_size)}`
    : 'Parquet HTTP Range Trace';

  const qLower = (reports[0].query ?? '').toLowerCase();
  const allCols = reports.flatMap((r) => r.analysis.files[0]?.columns ?? []);
  const queriedCols = qLower
    ? allCols.filter((c) => {
        const re = new RegExp(`\\b${c.column_name.toLowerCase().replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b`);
        return c.bytes_downloaded > 0 && re.test(qLower);
      })
    : [];
  const focusCol =
    (queriedCols.length > 0 ? queriedCols : allCols).sort(
      (a, b) => b.bytes_downloaded - a.bytes_downloaded,
    )[0]?.column_name ?? 'event_date';

  const firstCov =
    reports[0].analysis.files[0]?.columns.find((c) => c.column_name === focusCol)
      ?.row_group_coverage ?? [];
  const rgCount = Math.max(1, Math.min(48, firstCov.length || firstFile?.num_row_groups || 32));
  const stripX = 256;
  const stripW = 416;
  const gap = 2;
  const cellW = Math.max(5, Math.floor((stripW - gap * (rgCount - 1)) / rgCount));
  const actualStripW = rgCount * cellW + (rgCount - 1) * gap;

  let rowsSvg = '';
  reports.forEach((r, idx) => {
    const ry = panelY + 56 + idx * rowH;
    const cov =
      r.analysis.files[0]?.columns.find((c) => c.column_name === focusCol)?.row_group_coverage ??
      [];
    let cells = '';
    for (let i = 0; i < rgCount; i++) {
      const pct = cov[i] ?? 0;
      cells += `<rect x="${stripX + i * (cellW + gap)}" y="${ry}" width="${cellW}" height="22" rx="2.5" fill="${coverageColor(pct, theme)}"/>`;
    }
    const isBest = reports.length > 1 && r === best;
    const metricColor = isBest ? good : text;
    rowsSvg += `
      <text x="44" y="${ry + 15}" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="12" font-weight="600" fill="${text}">${esc(traceLabel(r).slice(0, 26))}</text>
      ${cells}
      <text x="${width - 44}" y="${ry + 15}" text-anchor="end" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="12" font-weight="600" fill="${metricColor}">${formatBytes(r.analysis.total_bytes_downloaded)} · ${r.analysis.http_request_count} reqs · ${r.analysis.row_group_pruning_pct.toFixed(1)}% pruned</text>
    `;
  });

  const bestWaves = best.analysis.serial_waves || Math.max(1, best.analysis.http_request_count);
  const b = best.analysis.category_breakdown;
  const totalCat = Math.max(
    1,
    b.data_page_bytes + b.dictionary_bytes + b.page_index_bytes + b.footer_bytes + b.bloom_filter_bytes + b.padding_bytes,
  );
  const segs = [
    { label: 'Data', bytes: b.data_page_bytes, color: accent },
    { label: 'Dict', bytes: b.dictionary_bytes, color: '#818cf8' },
    { label: 'PageIdx', bytes: b.page_index_bytes, color: good },
    { label: 'Footer', bytes: b.footer_bytes, color: warn },
  ];
  const barW = width - 88;
  let barCursor = 44;
  let barRects = '';
  for (const s of segs) {
    if (s.bytes <= 0) continue;
    const w = Math.max(3, Math.round((s.bytes / totalCat) * barW));
    const clampedW = Math.min(w, 44 + barW - barCursor);
    if (clampedW > 0) {
      barRects += `<rect x="${barCursor}" y="${breakdownY + 34}" width="${clampedW}" height="10" rx="2" fill="${s.color}"/>`;
      barCursor += clampedW;
    }
  }

  const spreadPill =
    reports.length > 1 && ratio > 1.05
      ? `<rect x="${width - 208}" y="20" width="180" height="28" rx="14" fill="${dark ? '#063326' : '#ecfdf5'}" stroke="${good}" stroke-width="1"/>
         <text x="${width - 118}" y="38" text-anchor="middle" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="12" font-weight="700" fill="${good}">${ratio.toFixed(1)}× LESS HTTP I/O</text>`
      : '';

  return `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}">
  <rect width="${width}" height="${height}" rx="14" fill="${bg}" stroke="${border}" stroke-width="1.5"/>
  <text x="28" y="38" font-family="-apple-system, BlinkMacSystemFont, Segoe UI, sans-serif" font-size="22" font-weight="800" fill="${text}">parq<tspan fill="${accent}">scope</tspan></text>
  <text x="150" y="38" font-family="-apple-system, BlinkMacSystemFont, Segoe UI, sans-serif" font-size="12.5" fill="${muted}">${esc(fileMeta)}</text>
  ${spreadPill}
  <rect x="28" y="54" width="${width - 56}" height="32" rx="7" fill="${panelAlt}" stroke="${border}"/>
  <text x="40" y="74" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="12" fill="${accent}">${esc((reports[0].query ?? 'Parquet HTTP Range Trace').slice(0, 118))}</text>
  <rect x="28" y="98" width="218" height="66" rx="9" fill="${panel}" stroke="${border}"/>
  <text x="42" y="118" font-family="-apple-system, sans-serif" font-size="11" fill="${muted}">Best Downloaded</text>
  <text x="42" y="146" font-family="ui-monospace, Menlo, monospace" font-size="17" font-weight="700" fill="${good}">${formatBytes(best.analysis.total_bytes_downloaded)}</text>
  <rect x="258" y="98" width="218" height="66" rx="9" fill="${panel}" stroke="${border}"/>
  <text x="272" y="118" font-family="-apple-system, sans-serif" font-size="11" fill="${muted}">Worst Downloaded</text>
  <text x="272" y="146" font-family="ui-monospace, Menlo, monospace" font-size="17" font-weight="700" fill="${reports.length > 1 ? bad : text}">${formatBytes(worst.analysis.total_bytes_downloaded)}</text>
  <rect x="488" y="98" width="214" height="66" rx="9" fill="${panel}" stroke="${border}"/>
  <text x="502" y="118" font-family="-apple-system, sans-serif" font-size="11" fill="${muted}">Best Pruning / Overlap</text>
  <text x="502" y="146" font-family="ui-monospace, Menlo, monospace" font-size="17" font-weight="700" fill="${text}">${best.analysis.row_group_pruning_pct.toFixed(1)}% · ${best.analysis.overlap_pct.toFixed(1)}%</text>
  <rect x="714" y="98" width="218" height="66" rx="9" fill="${panel}" stroke="${border}"/>
  <text x="728" y="118" font-family="-apple-system, sans-serif" font-size="11" fill="${muted}">Causal S3 RTT (20ms/wave)</text>
  <text x="728" y="146" font-family="ui-monospace, Menlo, monospace" font-size="17" font-weight="700" fill="${warn}">~${best.analysis.projected_s3_rtt_ms} ms (${bestWaves}w)</text>
  <rect x="28" y="${panelY}" width="${width - 56}" height="${panelH}" rx="10" fill="${panel}" stroke="${border}"/>
  <text x="44" y="${panelY + 26}" font-family="-apple-system, sans-serif" font-size="13" font-weight="700" fill="${text}">Column Access Heatmap: <tspan font-family="ui-monospace, Menlo, monospace" fill="${accent}">${esc(focusCol)}</tspan></text>
  <text x="${stripX}" y="${panelY + 46}" font-family="ui-monospace, Menlo, monospace" font-size="10" fill="${muted}">RG 0</text>
  <text x="${stripX + Math.floor(actualStripW / 2)}" y="${panelY + 46}" text-anchor="middle" font-family="ui-monospace, Menlo, monospace" font-size="10" fill="${muted}">RG ${Math.floor((rgCount - 1) / 2)}</text>
  <text x="${stripX + actualStripW}" y="${panelY + 46}" text-anchor="end" font-family="ui-monospace, Menlo, monospace" font-size="10" fill="${muted}">RG ${rgCount - 1}</text>
  ${rowsSvg}
  <rect x="28" y="${breakdownY}" width="${width - 56}" height="52" rx="9" fill="${panel}" stroke="${border}"/>
  <text x="44" y="${breakdownY + 22}" font-family="-apple-system, sans-serif" font-size="11.5" font-weight="600" fill="${muted}">Byte Conservation (${esc(traceLabel(best))}): Data ${formatBytes(b.data_page_bytes)} · Dict ${formatBytes(b.dictionary_bytes)} · PageIdx ${formatBytes(b.page_index_bytes)} · Footer ${formatBytes(b.footer_bytes)}</text>
  <rect x="44" y="${breakdownY + 34}" width="${barW}" height="10" rx="2" fill="${panelAlt}"/>
  ${barRects}
  <text x="${width - 28}" y="${height - 8}" text-anchor="end" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="11" fill="${muted}">parqscope Studio · dfbustosus.github.io/parqscope</text>
</svg>`;
}

export async function downloadPng2x(svgText: string, fileName: string): Promise<void> {
  const blob = new Blob([svgText], { type: 'image/svg+xml;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  try {
    const img = new Image();
    await new Promise<void>((resolve, reject) => {
      img.onload = () => resolve();
      img.onerror = (err) => reject(err);
      img.src = url;
    });
    const canvas = document.createElement('canvas');
    canvas.width = img.width * 2;
    canvas.height = img.height * 2;
    const ctx = canvas.getContext('2d');
    if (!ctx) return;
    ctx.scale(2, 2);
    ctx.drawImage(img, 0, 0);
    const pngUrl = canvas.toDataURL('image/png');
    const a = document.createElement('a');
    a.href = pngUrl;
    a.download = fileName;
    a.click();
  } finally {
    URL.revokeObjectURL(url);
  }
}

export async function encodeShareHash(report: TraceReport): Promise<string> {
  const jsonBytes = new TextEncoder().encode(JSON.stringify(report));
  const stream = new Blob([jsonBytes]).stream().pipeThrough(new CompressionStream('deflate'));
  const compressed = new Uint8Array(await new Response(stream).arrayBuffer());
  let bin = '';
  for (const b of compressed) bin += String.fromCharCode(b);
  const b64url = btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  return `#share=v1.${b64url}`;
}

export async function decodeShareHash(hash: string): Promise<TraceReport | null> {
  const clean = hash.replace(/^#?share=/, '');
  if (!clean.startsWith('v1.')) return null;
  const b64 = clean.slice(3).replace(/-/g, '+').replace(/_/g, '/');
  const pad = b64.length % 4 === 0 ? '' : '='.repeat(4 - (b64.length % 4));
  const bin = atob(b64 + pad);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  const stream = new Blob([bytes]).stream().pipeThrough(new DecompressionStream('deflate'));
  const text = await new Response(stream).text();
  return JSON.parse(text) as TraceReport;
}
