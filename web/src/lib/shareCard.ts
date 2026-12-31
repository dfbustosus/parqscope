import type { TraceReport } from '../types';
import { coverageColor, formatBytes, traceLabel } from './format';

function esc(s: string): string {
  return s
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&apos;');
}

function truncateStr(s: string, maxChars: number): string {
  if (s.length <= maxChars) return s;
  return `${s.slice(0, Math.max(1, maxChars - 1))}…`;
}

function drawKpiCard(opts: {
  x: number;
  y: number;
  w: number;
  label: string;
  value: string;
  sub: string;
  color: string;
  panel: string;
  border: string;
  muted: string;
}): string {
  const { x, y, w, label, value, sub, color, panel, border, muted } = opts;
  return `
  <rect x="${x}" y="${y}" width="${w}" height="62" rx="8" fill="${panel}" stroke="${border}" stroke-width="1"/>
  <rect x="${x}" y="${y}" width="${w}" height="3" rx="1.5" fill="${color}"/>
  <text x="${x + 12}" y="${y + 19}" class="sans" font-size="9.5" font-weight="700" letter-spacing="0.6" fill="${muted}">${esc(label)}</text>
  <text x="${x + 12}" y="${y + 39}" class="mono" font-size="16" font-weight="700" fill="${color}">${esc(value)}</text>
  <text x="${x + 12}" y="${y + 54}" class="mono" font-size="10" fill="${muted}">${esc(sub)}</text>`;
}

function drawHeatmapCells(
  x: number,
  y: number,
  totalW: number,
  h: number,
  coverage: number[],
  theme: 'dark' | 'light',
): string {
  const n = Math.max(1, Math.min(64, coverage.length || 32));
  const gap = 2;
  const cellW = Math.max(3, Math.floor((totalW - gap * Math.max(0, n - 1)) / n));
  let out = '';
  for (let i = 0; i < n; i++) {
    let pct = 0;
    if (coverage.length > 0 && coverage.length <= n) {
      pct = coverage[i] ?? 0;
    } else if (coverage.length > n) {
      const start = Math.floor((i * coverage.length) / n);
      const end = Math.max(start + 1, Math.floor(((i + 1) * coverage.length) / n));
      for (let j = start; j < Math.min(end, coverage.length); j++) {
        pct = Math.max(pct, coverage[j] ?? 0);
      }
    }
    const cx = x + i * (cellW + gap);
    out += `<rect x="${cx}" y="${y}" width="${cellW}" height="${h}" rx="3" fill="${coverageColor(pct, theme)}"/>`;
  }
  return out;
}

export function buildShareSvg(reports: TraceReport[], theme: 'dark' | 'light'): string {
  if (reports.length === 0) return '';
  const dark = theme === 'dark';
  const bg = dark ? '#090e1a' : '#ffffff';
  const bgEnd = dark ? '#0f172a' : '#f8fafc';
  const panel = dark ? '#11192c' : '#f8fafc';
  const panelAlt = dark ? '#152036' : '#f1f5f9';
  const border = dark ? '#1e2d4a' : '#cbd5e1';
  const text = dark ? '#f8fafc' : '#0f172a';
  const muted = dark ? '#94a3b8' : '#475569';
  const accent = dark ? '#38bdf8' : '#0284c7';
  const good = dark ? '#34d399' : '#059669';
  const goodBg = dark ? '#063326' : '#d1fae5';
  const warn = dark ? '#fbbf24' : '#d97706';
  const bad = dark ? '#f87171' : '#dc2626';
  const cellEmpty = dark ? '#1b263d' : '#e2e8f0';
  const cellLow = dark ? '#0c4a6e' : '#bae6fd';
  const cellMid = dark ? '#0284c7' : '#38bdf8';
  const cellHigh = dark ? '#38bdf8' : '#0369a1';

  const width = 960;
  const isCompare = reports.length > 1;
  const primaryCols = reports[0].analysis.files[0]?.columns ?? [];
  const rowsCount = Math.max(1, isCompare ? reports.length : Math.min(8, primaryCols.length || 1));

  const rowH = 36;
  const headerH = 166;
  const panelY = headerH + 10;
  const heatmapH = 74 + rowsCount * rowH;
  const breakdownY = panelY + heatmapH + 10;
  const breakdownH = 54;
  const footerH = 40;
  const height = breakdownY + breakdownH + footerH;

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
    ? `${firstFile.num_rows.toLocaleString('en-US')} rows · ${firstFile.num_row_groups} RGs · ${formatBytes(firstFile.file_size)}`
    : 'Parquet HTTP Range X-Ray';

  const pillText = isCompare
    ? `${ratio.toFixed(1)}× LESS HTTP I/O`
    : `${reports[0].analysis.row_group_pruning_pct.toFixed(1)}% RG PRUNED`;
  const pillW = Math.max(146, pillText.length * 8 + 26);
  const pillX = width - 28 - pillW;

  const queryPreview = truncateStr(
    reports.find((r) => r.query)?.query ?? 'Parquet HTTP Range Access Trace',
    114,
  );

  // KPI strip with top accent rails
  const kpiY = 96;
  const kpiW = 216;
  const kpiGap = 13;
  let kpiSvg = '';
  if (isCompare) {
    const bestWaves = best.analysis.serial_waves || Math.max(1, best.analysis.http_request_count);
    const totalRows = best.files.reduce((sum, f) => sum + f.num_rows, 0);
    const fileNote = best.files.length > 1 ? ` · ${best.files.length} files` : '';
    kpiSvg += drawKpiCard({
      x: 28,
      y: kpiY,
      w: kpiW,
      label: 'BEST DOWNLOAD',
      value: formatBytes(best.analysis.total_bytes_downloaded),
      sub: `${best.analysis.http_request_count} reqs · ${best.analysis.row_group_pruning_pct.toFixed(1)}% pruned`,
      color: good,
      panel,
      border,
      muted,
    });
    kpiSvg += drawKpiCard({
      x: 28 + (kpiW + kpiGap),
      y: kpiY,
      w: kpiW,
      label: 'WORST DOWNLOAD',
      value: formatBytes(worst.analysis.total_bytes_downloaded),
      sub: `${worst.analysis.http_request_count} reqs · ${worst.analysis.row_group_pruning_pct.toFixed(1)}% pruned`,
      color: bad,
      panel,
      border,
      muted,
    });
    kpiSvg += drawKpiCard({
      x: 28 + 2 * (kpiW + kpiGap),
      y: kpiY,
      w: kpiW,
      label: 'EGRESS SPREAD',
      value: `${ratio.toFixed(1)}×`,
      sub: `~${best.analysis.projected_s3_rtt_ms} ms vs ~${worst.analysis.projected_s3_rtt_ms} ms S3`,
      color: accent,
      panel,
      border,
      muted,
    });
    kpiSvg += drawKpiCard({
      x: 28 + 3 * (kpiW + kpiGap),
      y: kpiY,
      w: kpiW,
      label: 'CAUSAL S3 RTT (20ms/w)',
      value: `~${best.analysis.projected_s3_rtt_ms} ms (${bestWaves}w)`,
      sub: `${best.analysis.total_row_groups} RGs · ${totalRows.toLocaleString('en-US')} rows${fileNote}`,
      color: warn,
      panel,
      border,
      muted,
    });
  } else {
    const r = reports[0];
    const a = r.analysis;
    const waves = a.serial_waves || Math.max(1, a.http_request_count);
    const ovColor = a.overlap_pct > 5 ? warn : good;
    kpiSvg += drawKpiCard({
      x: 28,
      y: kpiY,
      w: kpiW,
      label: 'DOWNLOADED',
      value: formatBytes(a.total_bytes_downloaded),
      sub: `${a.dataset_coverage_pct.toFixed(2)}% of ${formatBytes(a.total_file_bytes)}`,
      color: accent,
      panel,
      border,
      muted,
    });
    kpiSvg += drawKpiCard({
      x: 28 + (kpiW + kpiGap),
      y: kpiY,
      w: kpiW,
      label: 'HTTP REQUESTS',
      value: `${a.http_request_count} reqs`,
      sub: `${waves} causal waves · ~${a.projected_s3_rtt_ms} ms S3`,
      color: text,
      panel,
      border,
      muted,
    });
    kpiSvg += drawKpiCard({
      x: 28 + 2 * (kpiW + kpiGap),
      y: kpiY,
      w: kpiW,
      label: 'ROW-GROUP PRUNING',
      value: `${a.row_group_pruning_pct.toFixed(1)}%`,
      sub: `${a.row_groups_touched}/${a.total_row_groups} row groups touched`,
      color: good,
      panel,
      border,
      muted,
    });
    kpiSvg += drawKpiCard({
      x: 28 + 3 * (kpiW + kpiGap),
      y: kpiY,
      w: kpiW,
      label: 'OVERLAP / WASTE',
      value: `${a.overlap_pct.toFixed(2)}%`,
      sub: `${formatBytes(a.overlap_bytes)} redundant bytes`,
      color: ovColor,
      panel,
      border,
      muted,
    });
  }

  const barX = 250;
  const barW = 456;
  const panelW = width - 56;
  const totalRgs = Math.max(1, reports[0].analysis.total_row_groups || firstFile?.num_row_groups || 32);
  const axisN = Math.max(1, Math.min(64, totalRgs));
  const axisGap = 2;
  const axisCellW = Math.max(3, Math.floor((barW - axisGap * Math.max(0, axisN - 1)) / axisN));
  const actualAxisW = axisN * axisCellW + axisGap * Math.max(0, axisN - 1);
  const lastRg = Math.max(0, totalRgs - 1);
  const midRg = Math.floor(lastRg / 2);

  let panelHeadingSvg = '';
  let rowsSvg = '';
  if (isCompare) {
    const qLower = (reports[0].query ?? '').toLowerCase();
    const allCols = reports.flatMap((r) => r.analysis.files[0]?.columns ?? []);
    const queriedCols = qLower
      ? allCols.filter((c) => {
          const escaped = c.column_name.toLowerCase().replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
          const re = new RegExp(`\\b${escaped}\\b`);
          return c.bytes_downloaded > 0 && re.test(qLower);
        })
      : [];
    const focusCol =
      (queriedCols.length > 0 ? queriedCols : allCols).sort(
        (a, b) => b.bytes_downloaded - a.bytes_downloaded,
      )[0]?.column_name ?? 'event_date';

    panelHeadingSvg = `
    <text x="44" y="${panelY + 27}" class="sans" font-size="13" font-weight="700" fill="${text}">Row-Group Access Map — Column <tspan class="mono" fill="${accent}">${esc(focusCol)}</tspan></text>
    <text x="${width - 44}" y="${panelY + 27}" class="sans" font-size="11" fill="${muted}" text-anchor="end">Downloaded · Reqs · Pruned</text>`;

    reports.forEach((r, idx) => {
      const ry = panelY + 58 + idx * rowH;
      const cov =
        r.analysis.files[0]?.columns.find((c) => c.column_name === focusCol)?.row_group_coverage ??
        [];
      const isBest = r === best;
      const metricColor = isBest ? good : muted;
      const altRow =
        idx % 2 === 1
          ? `<rect x="36" y="${ry - 6}" width="${panelW - 16}" height="${rowH}" rx="6" fill="${panelAlt}" opacity="0.55"/>`
          : '';
      rowsSvg += `
      ${altRow}
      <text x="44" y="${ry + 15}" class="mono" font-size="12" font-weight="600" fill="${text}">${esc(truncateStr(traceLabel(r), 24))}</text>
      ${drawHeatmapCells(barX, ry, barW, 22, cov, theme)}
      <text x="${width - 44}" y="${ry + 15}" class="mono" font-size="11.5" font-weight="${isBest ? '700' : '500'}" fill="${metricColor}" text-anchor="end">${formatBytes(r.analysis.total_bytes_downloaded)} · ${r.analysis.http_request_count} req · ${r.analysis.row_group_pruning_pct.toFixed(0)}%</text>`;
    });
  } else {
    const fname = firstFile?.file_name ?? 'file.parquet';
    panelHeadingSvg = `
    <text x="44" y="${panelY + 27}" class="sans" font-size="13" font-weight="700" fill="${text}">Column × Row-Group Access Heatmap — <tspan class="mono" fill="${accent}">${esc(fname)}</tspan></text>
    <text x="${width - 44}" y="${panelY + 27}" class="sans" font-size="11" fill="${muted}" text-anchor="end">Downloaded · Coverage</text>`;

    primaryCols.slice(0, 8).forEach((col, idx) => {
      const ry = panelY + 58 + idx * rowH;
      const altRow =
        idx % 2 === 1
          ? `<rect x="36" y="${ry - 6}" width="${panelW - 16}" height="${rowH}" rx="6" fill="${panelAlt}" opacity="0.55"/>`
          : '';
      rowsSvg += `
      ${altRow}
      <text x="44" y="${ry + 15}" class="mono" font-size="12" font-weight="600" fill="${text}">${esc(truncateStr(col.column_name, 24))}</text>
      ${drawHeatmapCells(barX, ry, barW, 22, col.row_group_coverage, theme)}
      <text x="${width - 44}" y="${ry + 15}" class="mono" font-size="11.5" fill="${muted}" text-anchor="end">${formatBytes(col.bytes_downloaded)} (${col.coverage_pct.toFixed(0)}%)</text>`;
    });
  }

  // Structural Byte Conservation Breakdown bar
  const bdReport = isCompare ? best : reports[0];
  const b = bdReport.analysis.category_breakdown;
  const otherBytes =
    b.header_bytes + b.bloom_filter_bytes + b.padding_bytes + b.out_of_bounds_bytes;
  const totalCat = Math.max(
    1,
    b.data_page_bytes + b.dictionary_bytes + b.page_index_bytes + b.footer_bytes + otherBytes,
  );
  const segs = [
    { bytes: b.data_page_bytes, color: accent },
    { bytes: b.dictionary_bytes, color: dark ? '#818cf8' : '#6366f1' },
    { bytes: b.page_index_bytes, color: warn },
    { bytes: b.footer_bytes, color: good },
    { bytes: otherBytes, color: dark ? '#64748b' : '#94a3b8' },
  ];
  const stackBarX = 44;
  const stackBarW = panelW - 32;
  let cursor = stackBarX;
  let barRects = '';
  for (const s of segs) {
    if (s.bytes <= 0) continue;
    const rawW = Math.max(3, Math.round((s.bytes / totalCat) * stackBarW));
    const clampedW = Math.min(rawW, stackBarX + stackBarW - cursor);
    if (clampedW > 0) {
      barRects += `<rect x="${cursor}" y="${breakdownY + 32}" width="${clampedW}" height="10" rx="2" fill="${s.color}"/>`;
      cursor += clampedW;
    }
  }

  const first = reports[0];
  const ver = first.environment?.parqscope_version || '0.2.5';
  const os = first.environment?.os || 'web';
  const arch = first.environment?.arch || 'studio';
  const tid = first.trace_id || 'trace';
  const fy = height - 15;
  const ly = fy - 9;

  return `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" role="img" aria-label="parqscope Parquet HTTP I/O visualization">
<defs>
  <linearGradient id="bgGrad" x1="0" y1="0" x2="0" y2="1">
    <stop offset="0%" stop-color="${bg}"/>
    <stop offset="100%" stop-color="${bgEnd}"/>
  </linearGradient>
  <linearGradient id="accentBar" x1="0" y1="0" x2="1" y2="0">
    <stop offset="0%" stop-color="${accent}"/>
    <stop offset="100%" stop-color="${good}"/>
  </linearGradient>
  <style>
    .sans { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; }
  </style>
</defs>
<rect width="${width}" height="${height}" rx="14" fill="url(#bgGrad)" stroke="${border}" stroke-width="1.5"/>
<rect x="0" y="0" width="${width}" height="4" rx="2" fill="url(#accentBar)"/>
<rect x="28" y="24" width="6" height="22" rx="2" fill="${accent}"/>
<rect x="37" y="29" width="6" height="17" rx="2" fill="${good}"/>
<rect x="46" y="24" width="6" height="22" rx="2" fill="${cellMid}"/>
<text x="62" y="42" class="sans" font-size="21" font-weight="800" letter-spacing="-0.4" fill="${text}">parq<tspan fill="${accent}">scope</tspan></text>
<text x="176" y="41" class="sans" font-size="12.5" fill="${muted}">Parquet HTTP Range X-Ray · ${esc(fileMeta)}</text>
<rect x="${pillX}" y="22" width="${pillW}" height="26" rx="13" fill="${goodBg}" stroke="${good}" stroke-width="1"/>
<text x="${pillX + Math.floor(pillW / 2)}" y="39" class="mono" font-size="11.5" font-weight="700" fill="${good}" text-anchor="middle">${esc(pillText)}</text>
<rect x="28" y="56" width="${panelW}" height="28" rx="6" fill="${panelAlt}" stroke="${border}" stroke-width="1"/>
<text x="38" y="74" class="mono" font-size="11.5" fill="${accent}">${esc(queryPreview)}</text>
${kpiSvg}
<rect x="28" y="${panelY}" width="${panelW}" height="${heatmapH}" rx="10" fill="${panel}" stroke="${border}" stroke-width="1"/>
${panelHeadingSvg}
<text x="${barX}" y="${panelY + 46}" class="mono" font-size="9.5" fill="${muted}">RG 0</text>
<text x="${barX + Math.floor(actualAxisW / 2)}" y="${panelY + 46}" class="mono" font-size="9.5" fill="${muted}" text-anchor="middle">RG ${midRg}</text>
<text x="${barX + actualAxisW}" y="${panelY + 46}" class="mono" font-size="9.5" fill="${muted}" text-anchor="end">RG ${lastRg}</text>
${rowsSvg}
<rect x="28" y="${breakdownY}" width="${panelW}" height="${breakdownH}" rx="10" fill="${panel}" stroke="${border}" stroke-width="1"/>
<text x="44" y="${breakdownY + 21}" class="sans" font-size="11.5" font-weight="600" fill="${text}">Byte Conservation Breakdown — <tspan class="mono" fill="${accent}">${esc(truncateStr(traceLabel(bdReport), 28))}</tspan></text>
<text x="${width - 44}" y="${breakdownY + 21}" class="mono" font-size="10.5" fill="${muted}" text-anchor="end">Data ${formatBytes(b.data_page_bytes)} · Dict ${formatBytes(b.dictionary_bytes)} · PageIdx ${formatBytes(b.page_index_bytes)} · Footer ${formatBytes(b.footer_bytes)}</text>
<rect x="${stackBarX}" y="${breakdownY + 32}" width="${stackBarW}" height="10" rx="5" fill="${cellEmpty}"/>
${barRects}
<rect x="28" y="${ly}" width="10" height="10" rx="2" fill="${cellEmpty}"/>
<text x="43" y="${fy}" class="sans" font-size="11" fill="${muted}">0%</text>
<rect x="72" y="${ly}" width="10" height="10" rx="2" fill="${cellLow}"/>
<text x="87" y="${fy}" class="sans" font-size="11" fill="${muted}">1–35%</text>
<rect x="134" y="${ly}" width="10" height="10" rx="2" fill="${cellMid}"/>
<text x="149" y="${fy}" class="sans" font-size="11" fill="${muted}">36–75%</text>
<rect x="204" y="${ly}" width="10" height="10" rx="2" fill="${cellHigh}"/>
<text x="219" y="${fy}" class="sans" font-size="11" fill="${muted}">76–100%</text>
<text x="${width - 28}" y="${fy}" class="mono" font-size="11" fill="${muted}" text-anchor="end">parqscope v${esc(ver)} · ${esc(os)}/${esc(arch)} · trace ${esc(tid)}</text>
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
