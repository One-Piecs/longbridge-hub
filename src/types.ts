export type MarketCode = 'US' | 'HK' | 'CN';
export type Priority = 'high' | 'low';
export type SessionMode = 'intraday' | 'all';
export type AdjustMode = 'none' | 'forward';
export type SubscribeChannel = 'quote' | 'depth' | 'trades' | 'brokers';

export type PeriodKey =
  | '1m'
  | '2m'
  | '3m'
  | '5m'
  | '10m'
  | '15m'
  | '20m'
  | '30m'
  | '45m'
  | '1h'
  | '2h'
  | '3h'
  | '4h'
  | '1d'
  | '1w'
  | '1M'
  | '1Q'
  | '1y';

export type TradeSessionName = 'Intraday' | 'Pre' | 'Post' | 'Overnight';

export type CalcIndexKey =
  | 'last_done'
  | 'change_value'
  | 'change_rate'
  | 'volume'
  | 'turnover'
  | 'ytd_change_rate'
  | 'turnover_rate'
  | 'total_market_value'
  | 'capital_flow'
  | 'amplitude'
  | 'volume_ratio'
  | 'pe_ttm_ratio'
  | 'pb_ratio'
  | 'dividend_ratio_ttm'
  | 'five_day_change_rate'
  | 'ten_day_change_rate'
  | 'half_year_change_rate'
  | 'five_minutes_change_rate';

export class HubError extends Error {
  readonly status: number;
  readonly code: string;
  readonly upstreamCode?: number;

  constructor(status: number, code: string, message: string, upstreamCode?: number) {
    super(message);
    this.name = 'HubError';
    this.status = status;
    this.code = code;
    this.upstreamCode = upstreamCode;
  }
}

export interface NormalizedPrePostQuote {
  lastDone: number | null;
  timestamp: string | null;
  time: number | null;
  volume: number;
  turnover: number | null;
  high: number | null;
  low: number | null;
  prevClose: number | null;
}

export interface NormalizedQuote {
  symbol: string;
  market: MarketCode;
  lastDone: number | null;
  prevClose: number | null;
  open: number | null;
  high: number | null;
  low: number | null;
  timestamp: string;
  time: number;
  volume: number;
  turnover: number | null;
  tradeStatus: string;
  preMarketQuote: NormalizedPrePostQuote | null;
  postMarketQuote: NormalizedPrePostQuote | null;
  overnightQuote: NormalizedPrePostQuote | null;
}

export interface NormalizedPushQuote {
  symbol: string;
  market: MarketCode;
  lastDone: number | null;
  open: number | null;
  high: number | null;
  low: number | null;
  timestamp: string;
  time: number;
  volume: number;
  turnover: number | null;
  tradeStatus: string;
  tradeSession: TradeSessionName;
  currentVolume: number;
  currentTurnover: number | null;
}

export interface NormalizedCandlestick {
  time: number;
  timestamp: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  turnover: number | null;
  session: TradeSessionName;
}

export interface NormalizedPushCandlestick {
  symbol: string;
  market: MarketCode;
  period: PeriodKey;
  isConfirmed: boolean;
  candlestick: NormalizedCandlestick;
}

export interface NormalizedStaticInfo {
  symbol: string;
  market: MarketCode;
  nameCn: string;
  nameEn: string;
  nameHk: string;
  exchange: string;
  currency: string;
  lotSize: number;
  totalShares: number;
  circulatingShares: number;
  hkShares: number;
  eps: number | null;
  epsTtm: number | null;
  bps: number | null;
  dividendYield: number | null;
  board: string;
}

export interface NormalizedDepthLevel {
  position: number;
  price: number | null;
  volume: number;
  orderNum: number;
}

export interface NormalizedDepth {
  symbol: string;
  market: MarketCode;
  asks: NormalizedDepthLevel[];
  bids: NormalizedDepthLevel[];
  timestamp: string;
}

export interface NormalizedBrokerLevel {
  position: number;
  brokerIds: number[];
}

export interface NormalizedBrokers {
  symbol: string;
  market: MarketCode;
  askBrokers: NormalizedBrokerLevel[];
  bidBrokers: NormalizedBrokerLevel[];
  timestamp: string;
}

export interface NormalizedTrade {
  price: number;
  volume: number;
  timestamp: string;
  time: number;
  tradeType: string;
  direction: 'Neutral' | 'Down' | 'Up';
  tradeSession: TradeSessionName;
}

export interface NormalizedIntradayLine {
  time: number;
  timestamp: string;
  price: number;
  volume: number;
  turnover: number | null;
  avgPrice: number | null;
}

export interface NormalizedCalcIndex {
  symbol: string;
  market: MarketCode;
  lastDone: number | null;
  changeValue: number | null;
  changeRate: number | null;
  volume: number | null;
  turnover: number | null;
  ytdChangeRate: number | null;
  turnoverRate: number | null;
  totalMarketValue: number | null;
  capitalFlow: number | null;
  amplitude: number | null;
  volumeRatio: number | null;
  peTtmRatio: number | null;
  pbRatio: number | null;
  dividendRatioTtm: number | null;
  fiveDayChangeRate: number | null;
  tenDayChangeRate: number | null;
  halfYearChangeRate: number | null;
  fiveMinutesChangeRate: number | null;
}

export interface NormalizedTradingSession {
  market: MarketCode | 'SG' | 'Crypto' | 'Unknown';
  sessions: Array<{
    beginTime: string;
    endTime: string;
    tradeSession: TradeSessionName;
  }>;
}

export interface NormalizedTradingDays {
  market: MarketCode;
  tradingDays: string[];
  halfTradingDays: string[];
}

export interface UpstreamPackageInfo {
  key: string;
  name: string;
  description: string;
  startAt: string;
  endAt: string;
}

export interface UpstreamMeta {
  ready: boolean;
  status: 'connected' | 'auth_required' | 'error';
  authMode: 'oauth' | 'apikey' | 'none';
  reason?: string;
  memberId?: number;
  quoteLevel?: string;
  packages: UpstreamPackageInfo[];
}

export interface UpstreamListeners {
  onQuote?: (event: NormalizedPushQuote) => void;
  onCandlestick?: (event: NormalizedPushCandlestick) => void;
  onDepth?: (event: NormalizedDepth) => void;
  onTrades?: (symbol: string, trades: NormalizedTrade[]) => void;
  onBrokers?: (event: NormalizedBrokers) => void;
}

export interface UpstreamQuoteClient {
  meta(): Promise<UpstreamMeta>;
  quote(symbols: string[]): Promise<NormalizedQuote[]>;
  staticInfo(symbols: string[]): Promise<NormalizedStaticInfo[]>;
  candlesticks(
    symbol: string,
    period: PeriodKey,
    count: number,
    adjust: AdjustMode,
    session: SessionMode,
  ): Promise<NormalizedCandlestick[]>;
  historyCandlesticksByDate(
    symbol: string,
    period: PeriodKey,
    adjust: AdjustMode,
    start: string | undefined,
    end: string | undefined,
    session: SessionMode,
  ): Promise<NormalizedCandlestick[]>;
  historyCandlesticksByOffset(
    symbol: string,
    period: PeriodKey,
    adjust: AdjustMode,
    forward: boolean,
    datetime: string | undefined,
    count: number,
    session: SessionMode,
  ): Promise<NormalizedCandlestick[]>;
  depth(symbol: string): Promise<NormalizedDepth>;
  trades(symbol: string, count: number): Promise<NormalizedTrade[]>;
  intraday(symbol: string, session: SessionMode): Promise<NormalizedIntradayLine[]>;
  calcIndexes(symbols: string[], indexes: CalcIndexKey[]): Promise<NormalizedCalcIndex[]>;
  tradingSession(): Promise<NormalizedTradingSession[]>;
  tradingDays(market: MarketCode, begin: string, end: string): Promise<NormalizedTradingDays>;
  subscribe(symbols: string[], channels: SubscribeChannel[]): Promise<void>;
  unsubscribe(symbols: string[], channels: SubscribeChannel[]): Promise<void>;
  subscribeCandlesticks(
    symbol: string,
    period: PeriodKey,
    session: SessionMode,
  ): Promise<NormalizedCandlestick[]>;
  unsubscribeCandlesticks(symbol: string, period: PeriodKey): Promise<void>;
  setListeners(listeners: UpstreamListeners): void;
  close?(): Promise<void> | void;
}
