import { TtlCache, type CacheStats } from './cache.js';
import { Singleflight, SymbolBatcher } from './coalescer.js';
import type { HubConfig } from './config.js';
import { PriorityRateLimiter, type RateLimiterStats } from './rate-limiter.js';
import { SubscriptionHub, type SubscriptionStats } from './subscription-hub.js';
import {
  type AdjustMode,
  type CalcIndexKey,
  HubError,
  type MarketCode,
  type NormalizedCalcIndex,
  type NormalizedCandlestick,
  type NormalizedDepth,
  type NormalizedIntradayLine,
  type NormalizedQuote,
  type NormalizedStaticInfo,
  type NormalizedTrade,
  type NormalizedTradingDays,
  type NormalizedTradingSession,
  type PeriodKey,
  type Priority,
  type SessionMode,
  type UpstreamMeta,
  type UpstreamQuoteClient,
} from './types.js';

const HISTORY_UNSUPPORTED_TTL_MS = 6 * 60 * 60 * 1000;

function klineTtlMs(period: PeriodKey): number {
  switch (period) {
    case '1m':
      return 3_000;
    case '2m':
    case '3m':
    case '5m':
      return 5_000;
    case '10m':
    case '15m':
    case '20m':
    case '30m':
    case '45m':
      return 10_000;
    case '1h':
    case '2h':
    case '3h':
    case '4h':
      return 20_000;
    default:
      return 60_000;
  }
}

export interface GatewayHealth {
  status: 'ok' | 'auth_required' | 'error';
  authRequired: boolean;
  uptimeSec: number;
  upstream: UpstreamMeta;
  rateLimiter: RateLimiterStats;
  subscriptions: SubscriptionStats;
  caches: {
    quote: CacheStats;
    staticInfo: CacheStats;
    kline: CacheStats;
  };
  historyUnsupportedUntil: number | null;
}

export class MarketGateway {
  readonly limiter: PriorityRateLimiter;
  readonly subscriptions: SubscriptionHub;

  private readonly upstream: UpstreamQuoteClient;
  private readonly config: HubConfig;
  private readonly now: () => number;
  private readonly startedAtMs: number;

  private readonly singleflight = new Singleflight();
  private readonly quoteCache: TtlCache<string, NormalizedQuote>;
  private readonly staticCache: TtlCache<string, NormalizedStaticInfo>;
  private readonly klineCache: TtlCache<string, NormalizedCandlestick[]>;
  private readonly quoteBatcher: SymbolBatcher<NormalizedQuote>;
  private readonly staticBatcher: SymbolBatcher<NormalizedStaticInfo>;

  private historyUnsupportedUntil = 0;

  constructor(options: {
    upstream: UpstreamQuoteClient;
    config: HubConfig;
    now?: () => number;
  }) {
    this.upstream = options.upstream;
    this.config = options.config;
    this.now = options.now ?? (() => Date.now());
    this.startedAtMs = this.now();

    this.limiter = new PriorityRateLimiter({
      ratePerSec: options.config.ratePerSec,
      burst: options.config.rateBurst,
      maxConcurrent: options.config.maxConcurrent,
      maxQueueSize: options.config.maxQueue,
      now: this.now,
    });

    this.subscriptions = new SubscriptionHub({
      upstream: options.upstream,
      limiter: this.limiter,
      maxSubscriptions: options.config.maxSubscriptions,
      unsubGraceMs: options.config.unsubGraceMs,
      now: this.now,
    });

    this.quoteCache = new TtlCache(2000, this.now);
    this.staticCache = new TtlCache(4000, this.now);
    this.klineCache = new TtlCache(2000, this.now);

    this.quoteBatcher = new SymbolBatcher<NormalizedQuote>({
      windowMs: 40,
      maxBatchSize: 500,
      limiter: this.limiter,
      label: 'quote',
      keyOf: (item) => item.symbol,
      fetchBatch: (symbols) => this.upstream.quote(symbols),
    });

    this.staticBatcher = new SymbolBatcher<NormalizedStaticInfo>({
      windowMs: 40,
      maxBatchSize: 500,
      limiter: this.limiter,
      label: 'staticInfo',
      keyOf: (item) => item.symbol,
      fetchBatch: (symbols) => this.upstream.staticInfo(symbols),
    });
  }

  async getMeta(): Promise<UpstreamMeta> {
    return this.upstream.meta();
  }

  async getHealth(): Promise<GatewayHealth> {
    const upstream = await this.upstream.meta();
    const status =
      upstream.ready && upstream.status === 'connected'
        ? 'ok'
        : upstream.status === 'auth_required'
          ? 'auth_required'
          : 'error';
    return {
      status,
      authRequired: status === 'auth_required',
      uptimeSec: Math.floor((this.now() - this.startedAtMs) / 1000),
      upstream,
      rateLimiter: this.limiter.stats(),
      subscriptions: this.subscriptions.stats(),
      caches: {
        quote: this.quoteCache.stats(),
        staticInfo: this.staticCache.stats(),
        kline: this.klineCache.stats(),
      },
      historyUnsupportedUntil: this.historyUnsupportedUntil > this.now() ? this.historyUnsupportedUntil : null,
    };
  }

  async getQuotes(
    symbols: string[],
    priority: Priority = 'high',
  ): Promise<{ quotes: NormalizedQuote[]; cacheHitCount: number; streamHitCount: number; coalesced: boolean }> {
    const results = new Map<string, NormalizedQuote>();
    const missing: string[] = [];
    let cacheHitCount = 0;
    let streamHitCount = 0;

    for (const symbol of symbols) {
      const live = this.subscriptions.getLiveQuote(symbol);
      if (live) {
        results.set(symbol, live.quote);
        streamHitCount += 1;
        continue;
      }
      const cached = this.quoteCache.get(symbol);
      if (cached) {
        results.set(symbol, cached);
        cacheHitCount += 1;
        continue;
      }
      missing.push(symbol);
    }

    let coalesced = false;
    if (missing.length > 0) {
      const fetched = await this.quoteBatcher.request(missing, priority);
      coalesced = fetched.coalesced;
      for (const [symbol, item] of fetched.items) {
        this.quoteCache.set(symbol, item, this.config.quoteTtlMs);
        results.set(symbol, item);
      }
    }

    const quotes = symbols
      .map((sym) => results.get(sym))
      .filter((item): item is NormalizedQuote => item !== undefined);

    return { quotes, cacheHitCount, streamHitCount, coalesced };
  }

  async getStaticInfo(
    symbols: string[],
    priority: Priority = 'high',
  ): Promise<{ items: NormalizedStaticInfo[]; cacheHitCount: number; coalesced: boolean }> {
    const results = new Map<string, NormalizedStaticInfo>();
    const missing: string[] = [];
    let cacheHitCount = 0;

    for (const symbol of symbols) {
      const cached = this.staticCache.get(symbol);
      if (cached) {
        results.set(symbol, cached);
        cacheHitCount += 1;
      } else {
        missing.push(symbol);
      }
    }

    let coalesced = false;
    if (missing.length > 0) {
      const fetched = await this.staticBatcher.request(missing, priority);
      coalesced = fetched.coalesced;
      for (const [symbol, item] of fetched.items) {
        this.staticCache.set(symbol, item, this.config.staticTtlMs);
        results.set(symbol, item);
      }
    }

    const items = symbols
      .map((sym) => results.get(sym))
      .filter((item): item is NormalizedStaticInfo => item !== undefined);

    return { items, cacheHitCount, coalesced };
  }

  async getCandlesticks(options: {
    symbol: string;
    period: PeriodKey;
    count: number;
    adjust: AdjustMode;
    session: SessionMode;
    priority?: Priority;
  }): Promise<{ candles: NormalizedCandlestick[]; source: 'stream' | 'cache' | 'upstream'; coalesced: boolean }> {
    const { symbol, period, count, adjust, session, priority = 'high' } = options;

    const liveBars = this.subscriptions.getLiveCandlesticks(symbol, period, count, adjust, session);
    if (liveBars) {
      return { candles: liveBars, source: 'stream', coalesced: false };
    }

    const cacheKey = `${symbol}:${period}:${count}:${adjust}:${session}`;
    const cached = this.klineCache.get(cacheKey);
    if (cached) {
      return { candles: cached, source: 'cache', coalesced: false };
    }

    const { value, coalesced } = await this.singleflight.run(cacheKey, () =>
      this.limiter.schedule(
        () => this.upstream.candlesticks(symbol, period, count, adjust, session),
        { priority, label: 'candlesticks' },
      ),
    );

    const sorted = [...value].sort((a, b) => a.time - b.time);
    this.klineCache.set(cacheKey, sorted, klineTtlMs(period));
    return { candles: sorted, source: 'upstream', coalesced };
  }

  async getHistoryCandlesticks(options: {
    symbol: string;
    period: PeriodKey;
    adjust: AdjustMode;
    session: SessionMode;
    mode: 'date' | 'offset';
    start?: string;
    end?: string;
    forward?: boolean;
    datetime?: string;
    count?: number;
    priority?: Priority;
  }): Promise<{ candles: NormalizedCandlestick[]; coalesced: boolean }> {
    if (this.historyUnsupportedUntil > this.now()) {
      throw new HubError(
        503,
        'HISTORY_QUOTA_EXCEEDED',
        'Longbridge historical candlestick quota unavailable (cached 301607 guard)',
        301607,
      );
    }

    const {
      symbol,
      period,
      adjust,
      session,
      mode,
      start,
      end,
      forward = false,
      datetime,
      count = 200,
      priority = 'high',
    } = options;

    const key =
      mode === 'date'
        ? `hist:date:${symbol}:${period}:${adjust}:${session}:${start ?? ''}:${end ?? ''}`
        : `hist:offset:${symbol}:${period}:${adjust}:${session}:${forward}:${datetime ?? ''}:${count}`;

    try {
      const { value, coalesced } = await this.singleflight.run(key, () =>
        this.limiter.schedule(
          () =>
            mode === 'date'
              ? this.upstream.historyCandlesticksByDate(symbol, period, adjust, start, end, session)
              : this.upstream.historyCandlesticksByOffset(
                  symbol,
                  period,
                  adjust,
                  forward,
                  datetime,
                  count,
                  session,
                ),
          { priority, label: 'history_candlesticks' },
        ),
      );
      const sorted = [...value].sort((a, b) => a.time - b.time);
      return { candles: sorted, coalesced };
    } catch (err) {
      // Isolate 301607 (limit:0 / quota exceeded) strictly to history queries; never degrade live feeds.
      if (err instanceof HubError && err.upstreamCode === 301607 && /limit:0\b/i.test(err.message)) {
        this.historyUnsupportedUntil = this.now() + HISTORY_UNSUPPORTED_TTL_MS;
      }
      throw err;
    }
  }

  async getDepth(symbol: string, priority: Priority = 'high'): Promise<NormalizedDepth> {
    const { value } = await this.singleflight.run(`depth:${symbol}`, () =>
      this.limiter.schedule(() => this.upstream.depth(symbol), { priority, label: 'depth' }),
    );
    return value;
  }

  async getTrades(symbol: string, count: number, priority: Priority = 'high'): Promise<NormalizedTrade[]> {
    const { value } = await this.singleflight.run(`trades:${symbol}:${count}`, () =>
      this.limiter.schedule(() => this.upstream.trades(symbol, count), { priority, label: 'trades' }),
    );
    return value;
  }

  async getIntraday(
    symbol: string,
    session: SessionMode,
    priority: Priority = 'high',
  ): Promise<NormalizedIntradayLine[]> {
    const { value } = await this.singleflight.run(`intraday:${symbol}:${session}`, () =>
      this.limiter.schedule(() => this.upstream.intraday(symbol, session), {
        priority,
        label: 'intraday',
      }),
    );
    return value;
  }

  async getCalcIndexes(
    symbols: string[],
    indexes: CalcIndexKey[],
    priority: Priority = 'high',
  ): Promise<NormalizedCalcIndex[]> {
    const key = `calc:${[...symbols].sort().join(',')}:${[...indexes].sort().join(',')}`;
    const { value } = await this.singleflight.run(key, () =>
      this.limiter.schedule(() => this.upstream.calcIndexes(symbols, indexes), {
        priority,
        label: 'calcIndexes',
      }),
    );
    return value;
  }

  async getTradingSession(priority: Priority = 'high'): Promise<NormalizedTradingSession[]> {
    const { value } = await this.singleflight.run('tradingSession', () =>
      this.limiter.schedule(() => this.upstream.tradingSession(), {
        priority,
        label: 'tradingSession',
      }),
    );
    return value;
  }

  async getTradingDays(
    market: MarketCode,
    begin: string,
    end: string,
    priority: Priority = 'high',
  ): Promise<NormalizedTradingDays> {
    const key = `tradingDays:${market}:${begin}:${end}`;
    const { value } = await this.singleflight.run(key, () =>
      this.limiter.schedule(() => this.upstream.tradingDays(market, begin, end), {
        priority,
        label: 'tradingDays',
      }),
    );
    return value;
  }

  close(): void {
    this.quoteBatcher.close();
    this.staticBatcher.close();
    this.subscriptions.close();
    this.limiter.close();
    this.quoteCache.clear();
    this.staticCache.clear();
    this.klineCache.clear();
  }
}
