export function formatBytes(bytes: number): string {
  const abs = Math.abs(bytes);
  const kib = 1024;
  const mib = 1024 * 1024;
  const gib = 1024 * 1024 * 1024;
  if (abs >= gib) return `${(bytes / gib).toFixed(3)} GiB`;
  if (abs >= mib) return `${(bytes / mib).toFixed(3)} MiB`;
  if (abs >= kib) return `${(bytes / kib).toFixed(2)} KiB`;
  return `${bytes} B`;
}

export function formatSignedBytes(delta: number): string {
  if (delta === 0) return '0 B';
  return delta > 0 ? `+${formatBytes(delta)}` : `-${formatBytes(Math.abs(delta))}`;
}

export function formatUsd(usd: number): string {
  const abs = Math.abs(usd);
  const sign = usd < 0 ? '-' : '';
  return `${sign}$${abs.toLocaleString('en-US', {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  })}`;
}

export interface CloudTier {
  id: string;
  name: string;
  rateLabel: string;
  usdPerGib: number;
  usdPer1kGet: number;
}

export const CLOUD_TIERS: readonly CloudTier[] = [
  {
    id: 's3-internet',
    name: 'AWS S3 Internet',
    rateLabel: '$0.09/GiB + $0.0004/1k GET',
    usdPerGib: 0.09,
    usdPer1kGet: 0.0004,
  },
  {
    id: 's3-cross-region',
    name: 'AWS S3 Cross-Region',
    rateLabel: '$0.02/GiB + $0.0004/1k GET',
    usdPerGib: 0.02,
    usdPer1kGet: 0.0004,
  },
  {
    id: 's3-same-region',
    name: 'AWS S3 Same-Region',
    rateLabel: '$0.00/GiB + $0.0004/1k GET',
    usdPerGib: 0.0,
    usdPer1kGet: 0.0004,
  },
  {
    id: 'cloudflare-r2',
    name: 'Cloudflare R2',
    rateLabel: '$0.00/GiB + $0.00036/1k GET',
    usdPerGib: 0.0,
    usdPer1kGet: 0.00036,
  },
  {
    id: 'gcs',
    name: 'Google Cloud Storage',
    rateLabel: '$0.08/GiB + $0.0004/1k GET',
    usdPerGib: 0.08,
    usdPer1kGet: 0.0004,
  },
];

const BYTES_PER_GIB = 1024 * 1024 * 1024;
const DAYS_PER_MONTH = 30;

export function computeMonthlyCloudCost(
  bytesPerQuery: number,
  requestsPerQuery: number,
  queriesPerDay: number,
  tier: CloudTier,
): number {
  const egressPerQuery = (bytesPerQuery / BYTES_PER_GIB) * tier.usdPerGib;
  const apiPerQuery = (requestsPerQuery / 1000) * tier.usdPer1kGet;
  return (egressPerQuery + apiPerQuery) * queriesPerDay * DAYS_PER_MONTH;
}

export function traceLabel(r: { label?: string; engine: { name: string; version?: string } }): string {
  if (r.label) return r.label;
  return r.engine.version ? `${r.engine.name} (${r.engine.version})` : r.engine.name;
}

export function coverageColor(pct: number, theme: 'dark' | 'light' = 'dark'): string {
  if (theme === 'light') {
    if (pct === 0) return '#e2e8f0';
    if (pct <= 35) return '#bae6fd';
    if (pct <= 75) return '#38bdf8';
    return '#0369a1';
  }
  if (pct === 0) return '#1b263d';
  if (pct <= 35) return '#0c4a6e';
  if (pct <= 75) return '#0284c7';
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
