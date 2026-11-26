export function formatNumber(val: number | string | null | undefined, decimals = 2): string {
  if (val === null || val === undefined || val === '') return '—';
  const num = typeof val === 'number' ? val : Number(val);
  if (Number.isNaN(num)) return String(val);
  return num.toLocaleString('en-US', {
    minimumFractionDigits: decimals,
    maximumFractionDigits: decimals,
  });
}

export function formatInteger(val: number | string | null | undefined): string {
  if (val === null || val === undefined || val === '') return '0';
  const num = typeof val === 'number' ? val : Number(val);
  if (Number.isNaN(num)) return String(val);
  return num.toLocaleString('en-US', { maximumFractionDigits: 0 });
}

export function formatMoney(
  val: number | string | null | undefined,
  currencyCode?: string | null
): string {
  if (val === null || val === undefined || val === '') return '—';
  const formatted = formatNumber(val, 2);
  if (!currencyCode) return `$${formatted} (Est. USD)`;
  return `${currencyCode} ${formatted}`;
}

export function formatPct(rate: number | null | undefined): string {
  if (rate === null || rate === undefined) return '0.00%';
  return `${(rate * 100).toFixed(2)}%`;
}

export function formatTimestamp(ts: string | null | undefined): string {
  if (!ts) return '—';
  const dt = new Date(ts);
  if (Number.isNaN(dt.getTime())) return ts;
  return dt.toISOString().replace('T', ' ').slice(0, 19) + ' UTC';
}
