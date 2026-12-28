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
  const bg = theme === 'dark' ? '#0b1120' : '#ffffff';
  const panel = theme === 'dark' ? '#111a2e' : '#f8fafc';
  const border = theme === 'dark' ? '#1f2e4d' : '#cbd5e1';
  const text = theme === 'dark' ? '#f1f5f9' : '#0f172a';
  const muted = theme === 'dark' ? '#94a3b8' : '#475569';
  const accent = theme === 'dark' ? '#38bdf8' : '#0284c7';

  const width = 920;
  const rowH = 34;
  const rows = reports.length;
  const height = 220 + rows * rowH;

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

  const focusCol =
    reports
      .flatMap((r) => r.analysis.files[0]?.columns ?? [])
      .sort((a, b) => b.bytes_downloaded - a.bytes_downloaded)[0]?.column_name ?? 'event_date';

  let rowsSvg = '';
  reports.forEach((r, idx) => {
    const ry = 176 + idx * rowH;
    const cov =
      r.analysis.files[0]?.columns.find((c) => c.column_name === focusCol)?.row_group_coverage ??
      [];
    const n = Math.max(1, Math.min(48, cov.length || 32));
    const cellW = Math.max(4, Math.floor((430 - 2 * (n - 1)) / n));
    let cells = '';
    for (let i = 0; i < n; i++) {
      const pct = cov[i] ?? 0;
      cells += `<rect x="${246 + i * (cellW + 2)}" y="${ry}" width="${cellW}" height="20" rx="2" fill="${coverageColor(pct, theme)}"/>`;
    }
    rowsSvg += `
      <text x="44" y="${ry + 15}" font-family="ui-monospace, Menlo, monospace" font-size="12" fill="${text}">${esc(traceLabel(r).slice(0, 24))}</text>
      ${cells}
      <text x="${width - 44}" y="${ry + 15}" text-anchor="end" font-family="ui-monospace, Menlo, monospace" font-size="12" fill="${muted}">${formatBytes(r.analysis.total_bytes_downloaded)} · ${r.analysis.http_request_count} reqs</text>
    `;
  });

  return `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}">
  <rect width="${width}" height="${height}" rx="14" fill="${bg}" stroke="${border}" stroke-width="1.5"/>
  <text x="28" y="38" font-family="-apple-system, BlinkMacSystemFont, Segoe UI, sans-serif" font-size="20" font-weight="700" fill="${text}">parqscope</text>
  <text x="142" y="38" font-family="-apple-system, BlinkMacSystemFont, Segoe UI, sans-serif" font-size="13" fill="${muted}">See exactly what your query downloaded over HTTP</text>
  <text x="28" y="60" font-family="ui-monospace, Menlo, monospace" font-size="12" fill="${accent}">${esc((reports[0].query ?? 'Parquet HTTP Range Trace').slice(0, 88))}</text>
  <rect x="28" y="76" width="272" height="48" rx="8" fill="${panel}" stroke="${border}"/>
  <text x="40" y="94" font-family="-apple-system, sans-serif" font-size="11" fill="${muted}">Best Download</text>
  <text x="40" y="114" font-family="ui-monospace, monospace" font-size="15" font-weight="700" fill="#34d399">${formatBytes(best.analysis.total_bytes_downloaded)}</text>
  <rect x="316" y="76" width="272" height="48" rx="8" fill="${panel}" stroke="${border}"/>
  <text x="328" y="94" font-family="-apple-system, sans-serif" font-size="11" fill="${muted}">Worst Download</text>
  <text x="328" y="114" font-family="ui-monospace, monospace" font-size="15" font-weight="700" fill="#f87171">${formatBytes(worst.analysis.total_bytes_downloaded)}</text>
  <rect x="604" y="76" width="288" height="48" rx="8" fill="${panel}" stroke="${border}"/>
  <text x="616" y="94" font-family="-apple-system, sans-serif" font-size="11" fill="${muted}">I/O Multiplier</text>
  <text x="616" y="114" font-family="ui-monospace, monospace" font-size="15" font-weight="700" fill="${accent}">${ratio.toFixed(1)}x difference</text>
  <rect x="28" y="138" width="${width - 56}" height="${52 + rows * rowH}" rx="10" fill="${panel}" stroke="${border}"/>
  <text x="44" y="162" font-family="-apple-system, sans-serif" font-size="13" font-weight="600" fill="${text}">Column Access Map: ${esc(focusCol)}</text>
  ${rowsSvg}
  <text x="${width - 28}" y="${height - 14}" text-anchor="end" font-family="ui-monospace, monospace" font-size="11" fill="${muted}">parqscope Studio · dfbustosus.github.io/parqscope</text>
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
