export function formatBytes(bytes: number): string {
  const kib = 1024;
  const mib = 1024 * 1024;
  const gib = 1024 * 1024 * 1024;
  if (bytes >= gib) return `${(bytes / gib).toFixed(3)} GiB`;
  if (bytes >= mib) return `${(bytes / mib).toFixed(3)} MiB`;
  if (bytes >= kib) return `${(bytes / kib).toFixed(2)} KiB`;
  return `${bytes} B`;
}

export function traceLabel(r: { label?: string; engine: { name: string; version?: string } }): string {
  if (r.label) return r.label;
  return r.engine.version ? `${r.engine.name} (${r.engine.version})` : r.engine.name;
}

export function coverageColor(pct: number, theme: 'dark' | 'light' = 'dark'): string {
  if (theme === 'light') {
    if (pct === 0) return '#e2e8f0';
    if (pct <= 30) return '#bae6fd';
    if (pct <= 70) return '#38bdf8';
    return '#0369a1';
  }
  if (pct === 0) return '#1e293b';
  if (pct <= 30) return '#0c4a6e';
  if (pct <= 70) return '#0284c7';
  return '#38bdf8';
}

export function regionColor(kind: string): string {
  switch (kind) {
    case 'data_page':
      return '#38bdf8';
    case 'dictionary_page':
      return '#818cf8';
    case 'bloom_filter':
      return '#34d399';
    case 'column_index':
    case 'offset_index':
      return '#fbbf24';
    case 'footer_metadata':
    case 'footer_length_and_magic':
      return '#f97316';
    default:
      return '#475569';
  }
}
