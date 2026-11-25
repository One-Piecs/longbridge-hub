import fs from 'node:fs';
import {
  AdjustType,
  CalcIndex,
  Config,
  Language,
  Market,
  NaiveDate,
  NaiveDatetime,
  OAuth,
  Period,
  PushCandlestickMode,
  QuoteContext,
  QuoteTransport,
  SubType,
  Time,
  TradeDirection,
  TradeSession,
  TradeSessions,
  TradeStatus,
  type Candlestick,
  type Depth,
  type Decimal,
  type ExtraConfigParams,
  type IntradayLine,
  type PrePostQuote,
  type PushBrokersEvent,
  type PushCandlestickEvent,
  type PushDepthEvent,
  type PushQuoteEvent,
  type PushTradesEvent,
  type SecurityCalcIndex,
  type SecurityQuote,
  type SecurityStaticInfo,
  type Trade,
} from 'longbridge';
import { resolveOAuthTokenPath, type HubConfig } from './config.js';
import { detectMarket } from './symbols.js';
import {
  type AdjustMode,
  type CalcIndexKey,
  HubError,
  type MarketCode,
  type NormalizedBrokers,
  type NormalizedCalcIndex,
  type NormalizedCandlestick,
  type NormalizedDepth,
  type NormalizedIntradayLine,
  type NormalizedPrePostQuote,
  type NormalizedPushCandlestick,
  type NormalizedPushQuote,
  type NormalizedQuote,
  type NormalizedStaticInfo,
  type NormalizedTrade,
  type NormalizedTradingDays,
  type NormalizedTradingSession,
  type PeriodKey,
  type SessionMode,
  type SubscribeChannel,
  type TradeSessionName,
  type UpstreamListeners,
  type UpstreamMeta,
  type UpstreamQuoteClient,
} from './types.js';

const PERIOD_TO_SDK: Record<PeriodKey, Period> = {
  '1m': Period.Min_1,
  '2m': Period.Min_2,
  '3m': Period.Min_3,
  '5m': Period.Min_5,
  '10m': Period.Min_10,
  '15m': Period.Min_15,
  '20m': Period.Min_20,
  '30m': Period.Min_30,
  '45m': Period.Min_45,
  '1h': Period.Min_60,
  '2h': Period.Min_120,
  '3h': Period.Min_180,
  '4h': Period.Min_240,
  '1d': Period.Day,
  '1w': Period.Week,
  '1M': Period.Month,
  '1Q': Period.Quarter,
  '1y': Period.Year,
};

const SDK_TO_PERIOD = new Map<Period, PeriodKey>(
  Object.entries(PERIOD_TO_SDK).map(([key, sdk]) => [sdk, key as PeriodKey]),
);

const CALC_INDEX_TO_SDK: Record<CalcIndexKey, CalcIndex> = {
  last_done: CalcIndex.LastDone,
  change_value: CalcIndex.ChangeValue,
  change_rate: CalcIndex.ChangeRate,
  volume: CalcIndex.Volume,
  turnover: CalcIndex.Turnover,
  ytd_change_rate: CalcIndex.YtdChangeRate,
  turnover_rate: CalcIndex.TurnoverRate,
  total_market_value: CalcIndex.TotalMarketValue,
  capital_flow: CalcIndex.CapitalFlow,
  amplitude: CalcIndex.Amplitude,
  volume_ratio: CalcIndex.VolumeRatio,
  pe_ttm_ratio: CalcIndex.PeTtmRatio,
  pb_ratio: CalcIndex.PbRatio,
  dividend_ratio_ttm: CalcIndex.DividendRatioTtm,
  five_day_change_rate: CalcIndex.FiveDayChangeRate,
  ten_day_change_rate: CalcIndex.TenDayChangeRate,
  half_year_change_rate: CalcIndex.HalfYearChangeRate,
  five_minutes_change_rate: CalcIndex.FiveMinutesChangeRate,
};

const CHANNEL_TO_SUBTYPE: Record<SubscribeChannel, SubType> = {
  quote: SubType.Quote,
  depth: SubType.Depth,
  brokers: SubType.Brokers,
  trades: SubType.Trade,
};

const MARKET_TO_SDK: Record<MarketCode, Market> = {
  US: Market.US,
  HK: Market.HK,
  CN: Market.CN,
};

const TRADE_STATUS_LABELS: Record<number, string> = {
  [TradeStatus.Normal]: 'Normal',
  [TradeStatus.Halted]: 'Halted',
  [TradeStatus.Delisted]: 'Delisted',
  [TradeStatus.Fuse]: 'Fuse',
  [TradeStatus.PrepareList]: 'PrepareList',
  [TradeStatus.CodeMoved]: 'CodeMoved',
  [TradeStatus.ToBeOpened]: 'ToBeOpened',
  [TradeStatus.SplitStockHalts]: 'SplitStockHalts',
  [TradeStatus.Expired]: 'Expired',
  [TradeStatus.WarrantPrepareList]: 'WarrantPrepareList',
  [TradeStatus.Suspend]: 'Suspend',
};

function toOptNum(val: Decimal | number | null | undefined): number | null {
  if (val === null || val === undefined) return null;
  const num = typeof val === 'number' ? val : Number(val.toString());
  return Number.isFinite(num) ? num : null;
}

function toReqNum(val: Decimal | number | null | undefined, fallback = 0): number {
  const num = toOptNum(val);
  return num === null ? fallback : num;
}

function toIsoAndTime(date: Date): { time: number; timestamp: string } {
  const ms = date.getTime();
  return {
    time: Math.floor(ms / 1000),
    timestamp: date.toISOString(),
  };
}

function mapTradeSession(session: TradeSession): TradeSessionName {
  switch (session) {
    case TradeSession.Pre:
      return 'Pre';
    case TradeSession.Post:
      return 'Post';
    case TradeSession.Overnight:
      return 'Overnight';
    case TradeSession.Intraday:
    default:
      return 'Intraday';
  }
}

function mapTradeStatus(status: TradeStatus): string {
  return TRADE_STATUS_LABELS[status] ?? String(status);
}

function mapDirection(dir: TradeDirection): 'Neutral' | 'Down' | 'Up' {
  switch (dir) {
    case TradeDirection.Down:
      return 'Down';
    case TradeDirection.Up:
      return 'Up';
    case TradeDirection.Neutral:
    default:
      return 'Neutral';
  }
}

function mapMarketFromSdk(market: Market): MarketCode | 'SG' | 'Crypto' | 'Unknown' {
  switch (market) {
    case Market.US:
      return 'US';
    case Market.HK:
      return 'HK';
    case Market.CN:
      return 'CN';
    case Market.SG:
      return 'SG';
    case Market.Crypto:
      return 'Crypto';
    default:
      return 'Unknown';
  }
}

function formatNaiveDate(d: NaiveDate): string {
  return `${d.year}-${String(d.month).padStart(2, '0')}-${String(d.day).padStart(2, '0')}`;
}

function formatSdkTime(t: Time): string {
  const hh = String(t.hour).padStart(2, '0');
  const mm = String(t.minute).padStart(2, '0');
  const raw = typeof (t as unknown as { toString: unknown }).toString === 'function'
    ? (t as unknown as { toString: () => string }).toString()
    : String(t.toString ?? '');
  if (/^\d{2}:\d{2}:\d{2}/.test(raw)) return raw.slice(0, 8);
  return `${hh}:${mm}:00`;
}

function toNaiveDate(dateStr: string): NaiveDate {
  const [y, m, d] = dateStr.split('-').map(Number);
  return new NaiveDate(y, m, d);
}

function toNaiveDatetime(datetimeStr: string): NaiveDatetime {
  const datePart = datetimeStr.slice(0, 10);
  const timePart = datetimeStr.length >= 19 ? datetimeStr.slice(11, 19) : '00:00:00';
  const [hh, mm, ss] = timePart.split(':').map(Number);
  return new NaiveDatetime(toNaiveDate(datePart), new Time(hh, mm, ss));
}

function normalizePrePostQuote(q: PrePostQuote | null): NormalizedPrePostQuote | null {
  if (!q) return null;
  const { time, timestamp } = toIsoAndTime(q.timestamp);
  return {
    lastDone: toOptNum(q.lastDone),
    timestamp,
    time,
    volume: Number(q.volume) || 0,
    turnover: toOptNum(q.turnover),
    high: toOptNum(q.high),
    low: toOptNum(q.low),
    prevClose: toOptNum(q.prevClose),
  };
}

function normalizeSecurityQuote(q: SecurityQuote): NormalizedQuote {
  const { time, timestamp } = toIsoAndTime(q.timestamp);
  return {
    symbol: q.symbol,
    market: detectMarket(q.symbol),
    lastDone: toOptNum(q.lastDone),
    prevClose: toOptNum(q.prevClose),
    open: toOptNum(q.open),
    high: toOptNum(q.high),
    low: toOptNum(q.low),
    timestamp,
    time,
    volume: Number(q.volume) || 0,
    turnover: toOptNum(q.turnover),
    tradeStatus: mapTradeStatus(q.tradeStatus),
    preMarketQuote: normalizePrePostQuote(q.preMarketQuote),
    postMarketQuote: normalizePrePostQuote(q.postMarketQuote),
    overnightQuote: normalizePrePostQuote(q.overnightQuote),
  };
}

function normalizeCandlestick(c: Candlestick): NormalizedCandlestick {
  const { time, timestamp } = toIsoAndTime(c.timestamp);
  return {
    time,
    timestamp,
    open: toReqNum(c.open),
    high: toReqNum(c.high),
    low: toReqNum(c.low),
    close: toReqNum(c.close),
    volume: Number(c.volume) || 0,
    turnover: toOptNum(c.turnover),
    session: mapTradeSession(c.tradeSession),
  };
}

function normalizeStaticInfo(info: SecurityStaticInfo): NormalizedStaticInfo {
  return {
    symbol: info.symbol,
    market: detectMarket(info.symbol),
    nameCn: info.nameCn,
    nameEn: info.nameEn,
    nameHk: info.nameHk,
    exchange: info.exchange,
    currency: info.currency,
    lotSize: info.lotSize,
    totalShares: info.totalShares,
    circulatingShares: info.circulatingShares,
    hkShares: info.hkShares,
    eps: toOptNum(info.eps),
    epsTtm: toOptNum(info.epsTtm),
    bps: toOptNum(info.bps),
    dividendYield: toOptNum(info.dividendYield),
    board: String(info.board),
  };
}

function normalizeDepthSide(levels: Depth[]) {
  return levels.map((lvl) => ({
    position: lvl.position,
    price: toOptNum(lvl.price),
    volume: Number(lvl.volume) || 0,
    orderNum: Number(lvl.orderNum) || 0,
  }));
}

function normalizeTrade(t: Trade): NormalizedTrade {
  const { time, timestamp } = toIsoAndTime(t.timestamp);
  return {
    price: toReqNum(t.price),
    volume: Number(t.volume) || 0,
    timestamp,
    time,
    tradeType: t.tradeType,
    direction: mapDirection(t.direction),
    tradeSession: mapTradeSession(t.tradeSession),
  };
}

function normalizeIntradayLine(line: IntradayLine): NormalizedIntradayLine {
  const { time, timestamp } = toIsoAndTime(line.timestamp);
  return {
    time,
    timestamp,
    price: toReqNum(line.price),
    volume: Number(line.volume) || 0,
    turnover: toOptNum(line.turnover),
    avgPrice: toOptNum(line.avgPrice),
  };
}

function normalizeCalcIndex(item: SecurityCalcIndex): NormalizedCalcIndex {
  return {
    symbol: item.symbol,
    market: detectMarket(item.symbol),
    lastDone: toOptNum(item.lastDone),
    changeValue: toOptNum(item.changeValue),
    changeRate: toOptNum(item.changeRate),
    volume: item.volume,
    turnover: toOptNum(item.turnover),
    ytdChangeRate: toOptNum(item.ytdChangeRate),
    turnoverRate: toOptNum(item.turnoverRate),
    totalMarketValue: toOptNum(item.totalMarketValue),
    capitalFlow: toOptNum(item.capitalFlow),
    amplitude: toOptNum(item.amplitude),
    volumeRatio: toOptNum(item.volumeRatio),
    peTtmRatio: toOptNum(item.peTtmRatio),
    pbRatio: toOptNum(item.pbRatio),
    dividendRatioTtm: toOptNum(item.dividendRatioTtm),
    fiveDayChangeRate: toOptNum(item.fiveDayChangeRate),
    tenDayChangeRate: toOptNum(item.tenDayChangeRate),
    halfYearChangeRate: toOptNum(item.halfYearChangeRate),
    fiveMinutesChangeRate: toOptNum(item.fiveMinutesChangeRate),
  };
}

export function mapLongbridgeError(err: unknown): HubError {
  if (err instanceof HubError) return err;
  const message = err instanceof Error ? err.message : String(err);
  const codeMatch = message.match(/\b(301\d{3})\b/);
  const upstreamCode = codeMatch ? Number(codeMatch[1]) : undefined;

  if (upstreamCode === 301600 || upstreamCode === 301603) {
    return new HubError(404, 'SYMBOL_NOT_FOUND', message, upstreamCode);
  }
  if (upstreamCode === 301604) {
    return new HubError(403, 'QUOTE_PERMISSION_DENIED', message, upstreamCode);
  }
  if (upstreamCode === 301606) {
    return new HubError(429, 'UPSTREAM_RATE_LIMITED', message, upstreamCode);
  }
  if (upstreamCode === 301607) {
    return new HubError(503, 'HISTORY_QUOTA_EXCEEDED', message, upstreamCode);
  }
  return new HubError(502, 'UPSTREAM_ERROR', message, upstreamCode);
}

export function buildSdkExtraParams(config: HubConfig): ExtraConfigParams {
  const language =
    config.language === 'en'
      ? Language.EN
      : config.language === 'zh-HK'
        ? Language.ZH_HK
        : Language.ZH_CN;
  return {
    enableOvernight: true,
    pushCandlestickMode:
      config.pushCandlestickMode === 'confirmed'
        ? PushCandlestickMode.Confirmed
        : PushCandlestickMode.Realtime,
    quoteTransport: QuoteTransport.WebSocket,
    enablePrintQuotePackages: false,
    language,
  };
}

function buildOAuthNonInteractive(clientId: string, callbackPort: number): Promise<OAuth> {
  return new Promise<OAuth>((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        reject(new HubError(503, 'AUTH_REQUIRED', 'Timed out loading OAuth token; run npm run auth'));
      }
    }, 10_000);
    timer.unref?.();

    OAuth.build(
      clientId,
      (_err, url) => {
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          reject(
            new HubError(
              503,
              'AUTH_REQUIRED',
              `OAuth token missing or expired (${url}); run npm run auth to authorize`,
            ),
          );
        }
      },
      callbackPort,
    ).then(
      (oauth) => {
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          resolve(oauth);
        }
      },
      (err) => {
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          reject(err);
        }
      },
    );
  });
}

/**
 * Thin read-only wrapper around the official Longbridge Node.js SDK QuoteContext.
 * Strictly never creates TradeContext or invokes any order/account mutation APIs.
 */
export class LongbridgeUpstream implements UpstreamQuoteClient {
  private readonly config: HubConfig;
  private ctx: QuoteContext | null = null;
  private authMode: UpstreamMeta['authMode'] = 'none';
  private authStatus: UpstreamMeta['status'] = 'auth_required';
  private authReason: string | undefined = 'Not initialized';
  private listeners: UpstreamListeners = {};
  private cachedMeta: { value: UpstreamMeta; expiresAt: number } | null = null;

  constructor(config: HubConfig) {
    this.config = config;
  }

  async init(): Promise<UpstreamMeta> {
    const extra = buildSdkExtraParams(this.config);
    const hasApiKey = Boolean(
      this.config.appKey && this.config.appSecret && this.config.accessToken,
    );

    try {
      let sdkConfig: Config | null = null;

      if (this.config.authMode === 'apikey' || (this.config.authMode === 'auto' && hasApiKey)) {
        if (!hasApiKey) {
          this.authMode = 'apikey';
          this.authStatus = 'auth_required';
          this.authReason = 'Missing LONGBRIDGE_APP_KEY / LONGBRIDGE_APP_SECRET / LONGBRIDGE_ACCESS_TOKEN';
          return this.meta();
        }
        sdkConfig = Config.fromApikey(
          this.config.appKey!,
          this.config.appSecret!,
          this.config.accessToken!,
          extra,
        );
        this.authMode = 'apikey';
      } else {
        const clientId = this.config.oauthClientId;
        if (!clientId) {
          this.authMode = 'none';
          this.authStatus = 'auth_required';
          this.authReason = 'OAuth not configured; run "npm run auth" to authenticate';
          return this.meta();
        }
        const tokenPath = resolveOAuthTokenPath(clientId);
        if (!fs.existsSync(tokenPath)) {
          this.authMode = 'oauth';
          this.authStatus = 'auth_required';
          this.authReason = `OAuth token file missing at ${tokenPath}; run "npm run auth"`;
          return this.meta();
        }
        const oauth = await buildOAuthNonInteractive(clientId, this.config.oauthCallbackPort);
        sdkConfig = Config.fromOAuth(oauth, extra);
        this.authMode = 'oauth';
      }

      this.ctx = await Promise.resolve(QuoteContext.new(sdkConfig));
      this.bindContextEvents(this.ctx);
      this.authStatus = 'connected';
      this.authReason = undefined;
    } catch (err) {
      if (err instanceof HubError && err.code === 'AUTH_REQUIRED') {
        this.authStatus = 'auth_required';
        this.authReason = err.message;
      } else {
        this.authStatus = 'error';
        this.authReason = err instanceof Error ? err.message : String(err);
      }
      this.ctx = null;
    }

    return this.meta();
  }

  setListeners(listeners: UpstreamListeners): void {
    this.listeners = listeners;
  }

  async meta(): Promise<UpstreamMeta> {
    if (!this.ctx) {
      return {
        ready: false,
        status: this.authStatus,
        authMode: this.authMode,
        reason: this.authReason,
        packages: [],
      };
    }
    if (this.cachedMeta && this.cachedMeta.expiresAt > Date.now()) {
      return this.cachedMeta.value;
    }
    try {
      const [memberId, quoteLevel, details] = await Promise.all([
        this.ctx.memberId(),
        this.ctx.quoteLevel(),
        this.ctx.quotePackageDetails(),
      ]);
      const meta: UpstreamMeta = {
        ready: true,
        status: 'connected',
        authMode: this.authMode,
        memberId,
        quoteLevel,
        packages: details.map((p) => ({
          key: p.key,
          name: p.name,
          description: p.description,
          startAt: p.startAt.toISOString(),
          endAt: p.endAt.toISOString(),
        })),
      };
      this.cachedMeta = { value: meta, expiresAt: Date.now() + 300_000 };
      return meta;
    } catch (err) {
      const mapped = mapLongbridgeError(err);
      return {
        ready: false,
        status: 'error',
        authMode: this.authMode,
        reason: mapped.message,
        packages: [],
      };
    }
  }

  async quote(symbols: string[]): Promise<NormalizedQuote[]> {
    const ctx = this.requireCtx();
    return this.call(() => ctx.quote(symbols).then((rows) => rows.map(normalizeSecurityQuote)));
  }

  async staticInfo(symbols: string[]): Promise<NormalizedStaticInfo[]> {
    const ctx = this.requireCtx();
    return this.call(() => ctx.staticInfo(symbols).then((rows) => rows.map(normalizeStaticInfo)));
  }

  async candlesticks(
    symbol: string,
    period: PeriodKey,
    count: number,
    adjust: AdjustMode,
    session: SessionMode,
  ): Promise<NormalizedCandlestick[]> {
    const ctx = this.requireCtx();
    return this.call(() =>
      ctx
        .candlesticks(
          symbol,
          PERIOD_TO_SDK[period],
          count,
          adjust === 'forward' ? AdjustType.ForwardAdjust : AdjustType.NoAdjust,
          session === 'all' ? TradeSessions.All : TradeSessions.Intraday,
        )
        .then((rows) => rows.map(normalizeCandlestick)),
    );
  }

  async historyCandlesticksByDate(
    symbol: string,
    period: PeriodKey,
    adjust: AdjustMode,
    start: string | undefined,
    end: string | undefined,
    session: SessionMode,
  ): Promise<NormalizedCandlestick[]> {
    const ctx = this.requireCtx();
    return this.call(() =>
      ctx
        .historyCandlesticksByDate(
          symbol,
          PERIOD_TO_SDK[period],
          adjust === 'forward' ? AdjustType.ForwardAdjust : AdjustType.NoAdjust,
          start ? toNaiveDate(start) : null,
          end ? toNaiveDate(end) : null,
          session === 'all' ? TradeSessions.All : TradeSessions.Intraday,
        )
        .then((rows) => rows.map(normalizeCandlestick)),
    );
  }

  async historyCandlesticksByOffset(
    symbol: string,
    period: PeriodKey,
    adjust: AdjustMode,
    forward: boolean,
    datetime: string | undefined,
    count: number,
    session: SessionMode,
  ): Promise<NormalizedCandlestick[]> {
    const ctx = this.requireCtx();
    return this.call(() =>
      ctx
        .historyCandlesticksByOffset(
          symbol,
          PERIOD_TO_SDK[period],
          adjust === 'forward' ? AdjustType.ForwardAdjust : AdjustType.NoAdjust,
          forward,
          datetime ? toNaiveDatetime(datetime) : null,
          count,
          session === 'all' ? TradeSessions.All : TradeSessions.Intraday,
        )
        .then((rows) => rows.map(normalizeCandlestick)),
    );
  }

  async depth(symbol: string): Promise<NormalizedDepth> {
    const ctx = this.requireCtx();
    return this.call(async () => {
      const d = await ctx.depth(symbol);
      return {
        symbol,
        market: detectMarket(symbol),
        asks: normalizeDepthSide(d.asks),
        bids: normalizeDepthSide(d.bids),
        timestamp: new Date().toISOString(),
      };
    });
  }

  async trades(symbol: string, count: number): Promise<NormalizedTrade[]> {
    const ctx = this.requireCtx();
    return this.call(() => ctx.trades(symbol, count).then((rows) => rows.map(normalizeTrade)));
  }

  async intraday(symbol: string, session: SessionMode): Promise<NormalizedIntradayLine[]> {
    const ctx = this.requireCtx();
    return this.call(() =>
      ctx
        .intraday(symbol, session === 'all' ? TradeSessions.All : TradeSessions.Intraday)
        .then((rows) => rows.map(normalizeIntradayLine)),
    );
  }

  async calcIndexes(symbols: string[], indexes: CalcIndexKey[]): Promise<NormalizedCalcIndex[]> {
    const ctx = this.requireCtx();
    return this.call(() =>
      ctx
        .calcIndexes(
          symbols,
          indexes.map((k) => CALC_INDEX_TO_SDK[k]),
        )
        .then((rows) => rows.map(normalizeCalcIndex)),
    );
  }

  async tradingSession(): Promise<NormalizedTradingSession[]> {
    const ctx = this.requireCtx();
    return this.call(async () => {
      const list = await ctx.tradingSession();
      return list.map((item) => ({
        market: mapMarketFromSdk(item.market),
        sessions: item.tradeSessions.map((s) => ({
          beginTime: formatSdkTime(s.beginTime),
          endTime: formatSdkTime(s.endTime),
          tradeSession: mapTradeSession(s.tradeSession),
        })),
      }));
    });
  }

  async tradingDays(market: MarketCode, begin: string, end: string): Promise<NormalizedTradingDays> {
    const ctx = this.requireCtx();
    return this.call(async () => {
      const res = await ctx.tradingDays(MARKET_TO_SDK[market], toNaiveDate(begin), toNaiveDate(end));
      return {
        market,
        tradingDays: res.tradingDays.map(formatNaiveDate),
        halfTradingDays: res.halfTradingDays.map(formatNaiveDate),
      };
    });
  }

  async subscribe(symbols: string[], channels: SubscribeChannel[]): Promise<void> {
    const ctx = this.requireCtx();
    return this.call(() =>
      ctx.subscribe(
        symbols,
        channels.map((ch) => CHANNEL_TO_SUBTYPE[ch]),
      ),
    );
  }

  async unsubscribe(symbols: string[], channels: SubscribeChannel[]): Promise<void> {
    const ctx = this.requireCtx();
    return this.call(() =>
      ctx.unsubscribe(
        symbols,
        channels.map((ch) => CHANNEL_TO_SUBTYPE[ch]),
      ),
    );
  }

  async subscribeCandlesticks(
    symbol: string,
    period: PeriodKey,
    session: SessionMode,
  ): Promise<NormalizedCandlestick[]> {
    const ctx = this.requireCtx();
    return this.call(() =>
      ctx
        .subscribeCandlesticks(
          symbol,
          PERIOD_TO_SDK[period],
          session === 'all' ? TradeSessions.All : TradeSessions.Intraday,
        )
        .then((rows) => rows.map(normalizeCandlestick)),
    );
  }

  async unsubscribeCandlesticks(symbol: string, period: PeriodKey): Promise<void> {
    const ctx = this.requireCtx();
    return this.call(() => ctx.unsubscribeCandlesticks(symbol, PERIOD_TO_SDK[period]));
  }

  private requireCtx(): QuoteContext {
    if (!this.ctx) {
      throw new HubError(
        503,
        this.authStatus === 'auth_required' ? 'AUTH_REQUIRED' : 'UPSTREAM_UNAVAILABLE',
        this.authReason ?? 'Longbridge QuoteContext is not initialized',
      );
    }
    return this.ctx;
  }

  private async call<T>(fn: () => Promise<T>): Promise<T> {
    try {
      return await fn();
    } catch (err) {
      throw mapLongbridgeError(err);
    }
  }

  private bindContextEvents(ctx: QuoteContext): void {
    ctx.setOnQuote((err: Error | null, event: PushQuoteEvent) => {
      if (err || !event) return;
      const q = event.data;
      const { time, timestamp } = toIsoAndTime(q.timestamp);
      this.listeners.onQuote?.({
        symbol: event.symbol,
        market: detectMarket(event.symbol),
        lastDone: toOptNum(q.lastDone),
        open: toOptNum(q.open),
        high: toOptNum(q.high),
        low: toOptNum(q.low),
        timestamp,
        time,
        volume: Number(q.volume) || 0,
        turnover: toOptNum(q.turnover),
        tradeStatus: mapTradeStatus(q.tradeStatus),
        tradeSession: mapTradeSession(q.tradeSession),
        currentVolume: Number(q.currentVolume) || 0,
        currentTurnover: toOptNum(q.currentTurnover),
      });
    });

    ctx.setOnCandlestick((err: Error | null, event: PushCandlestickEvent) => {
      if (err || !event) return;
      const period = SDK_TO_PERIOD.get(event.data.period);
      if (!period) return;
      this.listeners.onCandlestick?.({
        symbol: event.symbol,
        market: detectMarket(event.symbol),
        period,
        isConfirmed: event.data.isConfirmed,
        candlestick: normalizeCandlestick(event.data.candlestick),
      });
    });

    ctx.setOnDepth((err: Error | null, event: PushDepthEvent) => {
      if (err || !event) return;
      this.listeners.onDepth?.({
        symbol: event.symbol,
        market: detectMarket(event.symbol),
        asks: normalizeDepthSide(event.data.asks),
        bids: normalizeDepthSide(event.data.bids),
        timestamp: new Date().toISOString(),
      });
    });

    ctx.setOnTrades((err: Error | null, event: PushTradesEvent) => {
      if (err || !event) return;
      this.listeners.onTrades?.(event.symbol, event.data.trades.map(normalizeTrade));
    });

    ctx.setOnBrokers((err: Error | null, event: PushBrokersEvent) => {
      if (err || !event) return;
      this.listeners.onBrokers?.({
        symbol: event.symbol,
        market: detectMarket(event.symbol),
        askBrokers: event.data.askBrokers.map((b) => ({
          position: b.position,
          brokerIds: [...b.brokerIds],
        })),
        bidBrokers: event.data.bidBrokers.map((b) => ({
          position: b.position,
          brokerIds: [...b.brokerIds],
        })),
        timestamp: new Date().toISOString(),
      });
    });
  }
}
