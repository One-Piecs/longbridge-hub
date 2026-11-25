import {
  type AdjustMode,
  type CalcIndexKey,
  HubError,
  type MarketCode,
  type PeriodKey,
  type SessionMode,
  type SubscribeChannel,
} from './types.js';

const SYMBOL_RE = /^[A-Z0-9._-]+\.(US|HK|SH|SZ)$/;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const DATETIME_RE = /^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2})?$/;

const PERIOD_MAP = new Map<string, PeriodKey>([
  ['1m', '1m'],
  ['min_1', '1m'],
  ['2m', '2m'],
  ['min_2', '2m'],
  ['3m', '3m'],
  ['min_3', '3m'],
  ['5m', '5m'],
  ['min_5', '5m'],
  ['10m', '10m'],
  ['min_10', '10m'],
  ['15m', '15m'],
  ['min_15', '15m'],
  ['20m', '20m'],
  ['min_20', '20m'],
  ['30m', '30m'],
  ['min_30', '30m'],
  ['45m', '45m'],
  ['min_45', '45m'],
  ['1h', '1h'],
  ['60m', '1h'],
  ['min_60', '1h'],
  ['2h', '2h'],
  ['min_120', '2h'],
  ['3h', '3h'],
  ['min_180', '3h'],
  ['4h', '4h'],
  ['min_240', '4h'],
  ['1d', '1d'],
  ['day', '1d'],
  ['1w', '1w'],
  ['week', '1w'],
  ['1M', '1M'],
  ['month', '1M'],
  ['1Q', '1Q'],
  ['quarter', '1Q'],
  ['1y', '1y'],
  ['year', '1y'],
]);

const VALID_CHANNELS = new Set<SubscribeChannel>(['quote', 'depth', 'trades', 'brokers']);

const VALID_CALC_INDEXES = new Set<CalcIndexKey>([
  'last_done',
  'change_value',
  'change_rate',
  'volume',
  'turnover',
  'ytd_change_rate',
  'turnover_rate',
  'total_market_value',
  'capital_flow',
  'amplitude',
  'volume_ratio',
  'pe_ttm_ratio',
  'pb_ratio',
  'dividend_ratio_ttm',
  'five_day_change_rate',
  'ten_day_change_rate',
  'half_year_change_rate',
  'five_minutes_change_rate',
]);

export const DEFAULT_CALC_INDEXES: CalcIndexKey[] = [
  'last_done',
  'change_value',
  'change_rate',
  'volume',
  'turnover',
  'turnover_rate',
  'total_market_value',
  'pe_ttm_ratio',
  'pb_ratio',
  'dividend_ratio_ttm',
];

/**
 * Normalize and validate a security symbol across US (.US), HK (.HK), and CN (.SH/.SZ).
 * Leading zeros on numeric HK equities (e.g. 00700.HK -> 700.HK) are stripped to match
 * Longbridge canonical tickers while preserving alphanumeric HK codes and 6-digit CN codes.
 */
export function normalizeSymbol(raw: string): string {
  if (typeof raw !== 'string') {
    throw new HubError(400, 'INVALID_SYMBOL', 'Symbol must be a string');
  }
  const upper = raw.trim().toUpperCase();
  if (!SYMBOL_RE.test(upper)) {
    throw new HubError(
      400,
      'INVALID_SYMBOL',
      `Invalid symbol "${raw}". Expected suffix .US, .HK, .SH, or .SZ`,
    );
  }
  const dotIdx = upper.lastIndexOf('.');
  const code = upper.slice(0, dotIdx);
  const suffix = upper.slice(dotIdx + 1);

  if (!code) {
    throw new HubError(400, 'INVALID_SYMBOL', `Invalid symbol "${raw}"`);
  }
  if (suffix === 'HK' && /^\d+$/.test(code)) {
    const stripped = code.replace(/^0+/, '') || '0';
    if (stripped === '0') {
      throw new HubError(400, 'INVALID_SYMBOL', `Invalid HK symbol "${raw}"`);
    }
    return `${stripped}.HK`;
  }
  if ((suffix === 'SH' || suffix === 'SZ') && !/^\d{6}$/.test(code)) {
    throw new HubError(
      400,
      'INVALID_SYMBOL',
      `Invalid CN symbol "${raw}". Expected 6-digit code with .SH or .SZ`,
    );
  }
  return `${code}.${suffix}`;
}

/**
 * Normalize a comma-separated string or array of symbols, deduplicating while preserving order.
 */
export function normalizeSymbols(rawList: string | string[], max = 500): string[] {
  const tokens = Array.isArray(rawList)
    ? rawList.flatMap((entry) => String(entry).split(','))
    : String(rawList).split(',');
  const seen = new Set<string>();
  const result: string[] = [];
  for (const token of tokens) {
    const trimmed = token.trim();
    if (!trimmed) continue;
    const normalized = normalizeSymbol(trimmed);
    if (!seen.has(normalized)) {
      seen.add(normalized);
      result.push(normalized);
    }
  }
  if (result.length === 0) {
    throw new HubError(400, 'MISSING_SYMBOLS', 'At least one valid symbol is required');
  }
  if (result.length > max) {
    throw new HubError(400, 'TOO_MANY_SYMBOLS', `At most ${max} symbols may be requested at once`);
  }
  return result;
}

export function detectMarket(symbol: string): MarketCode {
  const upper = symbol.toUpperCase();
  if (upper.endsWith('.US')) return 'US';
  if (upper.endsWith('.HK')) return 'HK';
  if (upper.endsWith('.SH') || upper.endsWith('.SZ')) return 'CN';
  throw new HubError(400, 'INVALID_SYMBOL', `Unsupported market for symbol "${symbol}"`);
}

export function parsePeriod(raw: string | undefined, fallback: PeriodKey = '1m'): PeriodKey {
  if (!raw || !raw.trim()) return fallback;
  const trimmed = raw.trim();
  const exact = PERIOD_MAP.get(trimmed);
  if (exact) return exact;
  if (trimmed === '1M' || trimmed === '1Q') return trimmed;
  const lower = trimmed.toLowerCase();
  const matched = PERIOD_MAP.get(lower);
  if (matched) return matched;
  throw new HubError(400, 'INVALID_PERIOD', `Unsupported period "${raw}"`);
}

export function parseSessionMode(
  raw: string | undefined,
  market: MarketCode,
): SessionMode {
  if (!raw || !raw.trim()) {
    return market === 'US' ? 'all' : 'intraday';
  }
  const lower = raw.trim().toLowerCase();
  if (lower !== 'intraday' && lower !== 'all') {
    throw new HubError(400, 'INVALID_SESSION', `Unsupported session "${raw}" (use intraday or all)`);
  }
  return market === 'US' ? lower : 'intraday';
}

export function parseAdjustMode(raw: string | undefined): AdjustMode {
  if (!raw || !raw.trim()) return 'none';
  const lower = raw.trim().toLowerCase();
  if (lower === 'none' || lower === 'noadjust' || lower === 'no') return 'none';
  if (lower === 'forward' || lower === 'forwardadjust') return 'forward';
  throw new HubError(400, 'INVALID_ADJUST', `Unsupported adjust mode "${raw}" (use none or forward)`);
}

export function parseMarketParam(raw: string | undefined): MarketCode {
  if (!raw || !raw.trim()) {
    throw new HubError(400, 'MISSING_MARKET', 'market query parameter is required (US, HK, or CN)');
  }
  const upper = raw.trim().toUpperCase();
  if (upper === 'US' || upper === 'HK' || upper === 'CN') return upper;
  throw new HubError(400, 'INVALID_MARKET', `Unsupported market "${raw}" (use US, HK, or CN)`);
}

export function parseDateParam(raw: string | undefined, fieldName: string): string {
  if (!raw || !raw.trim()) {
    throw new HubError(400, 'MISSING_DATE', `${fieldName} is required (YYYY-MM-DD)`);
  }
  const value = raw.trim();
  if (!DATE_RE.test(value)) {
    throw new HubError(400, 'INVALID_DATE', `Invalid ${fieldName} "${raw}" (expected YYYY-MM-DD)`);
  }
  const [y, m, d] = value.split('-').map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d));
  if (dt.getUTCFullYear() !== y || dt.getUTCMonth() !== m - 1 || dt.getUTCDate() !== d) {
    throw new HubError(400, 'INVALID_DATE', `Invalid calendar date "${raw}"`);
  }
  return value;
}

export function parseOptionalDateParam(raw: string | undefined, fieldName: string): string | undefined {
  if (!raw || !raw.trim()) return undefined;
  return parseDateParam(raw, fieldName);
}

export function parseOptionalDatetimeParam(raw: string | undefined, fieldName: string): string | undefined {
  if (!raw || !raw.trim()) return undefined;
  const value = raw.trim();
  if (!DATETIME_RE.test(value)) {
    throw new HubError(
      400,
      'INVALID_DATETIME',
      `Invalid ${fieldName} "${raw}" (expected YYYY-MM-DD or YYYY-MM-DDTHH:mm:ss)`,
    );
  }
  const datePart = value.slice(0, 10);
  parseDateParam(datePart, fieldName);
  return value.includes(' ') ? value.replace(' ', 'T') : value;
}

export function parseChannels(raw: unknown): SubscribeChannel[] {
  if (raw === undefined || raw === null) return ['quote'];
  if (!Array.isArray(raw)) {
    throw new HubError(400, 'INVALID_CHANNELS', 'channels must be an array');
  }
  const seen = new Set<SubscribeChannel>();
  for (const entry of raw) {
    if (typeof entry !== 'string') {
      throw new HubError(400, 'INVALID_CHANNELS', 'Each channel must be a string');
    }
    const lower = entry.trim().toLowerCase() as SubscribeChannel;
    if (!VALID_CHANNELS.has(lower)) {
      throw new HubError(400, 'INVALID_CHANNELS', `Unsupported channel "${entry}"`);
    }
    seen.add(lower);
  }
  return seen.size > 0 ? [...seen] : ['quote'];
}

export function parseCalcIndexes(raw: string | undefined): CalcIndexKey[] {
  if (!raw || !raw.trim()) return DEFAULT_CALC_INDEXES;
  const seen = new Set<CalcIndexKey>();
  for (const token of raw.split(',')) {
    const key = token.trim().toLowerCase() as CalcIndexKey;
    if (!key) continue;
    if (!VALID_CALC_INDEXES.has(key)) {
      throw new HubError(400, 'INVALID_INDEX', `Unsupported calc index "${token}"`);
    }
    seen.add(key);
  }
  return seen.size > 0 ? [...seen] : DEFAULT_CALC_INDEXES;
}

export function parsePositiveInt(
  raw: string | undefined,
  fallback: number,
  min: number,
  max: number,
  fieldName: string,
): number {
  if (raw === undefined || raw === null || raw.trim() === '') return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new HubError(400, 'INVALID_NUMBER', `${fieldName} must be an integer between ${min} and ${max}`);
  }
  return n;
}
