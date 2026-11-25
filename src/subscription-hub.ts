import type { PriorityRateLimiter } from './rate-limiter.js';
import {
  detectMarket,
  normalizeSymbol,
  normalizeSymbols,
  parseChannels,
  parsePeriod,
  parseSessionMode,
} from './symbols.js';
import {
  HubError,
  type NormalizedBrokers,
  type NormalizedCandlestick,
  type NormalizedDepth,
  type NormalizedPrePostQuote,
  type NormalizedPushCandlestick,
  type NormalizedPushQuote,
  type NormalizedQuote,
  type NormalizedTrade,
  type PeriodKey,
  type SessionMode,
  type SubscribeChannel,
  type UpstreamQuoteClient,
} from './types.js';

export interface OutboundSocket {
  readonly OPEN: number;
  readonly readyState: number;
  readonly bufferedAmount: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
}

interface ClientSession {
  id: number;
  ws: OutboundSocket;
  marketKeys: Set<string>;
  candleKeys: Set<string>;
}

interface MarketSubEntry {
  symbol: string;
  channel: SubscribeChannel;
  refCount: number;
  graceTimer: ReturnType<typeof setTimeout> | null;
}

interface CandleSubEntry {
  symbol: string;
  period: PeriodKey;
  session: SessionMode;
  refCount: number;
  graceTimer: ReturnType<typeof setTimeout> | null;
}

export interface SubscriptionStats {
  connectedClients: number;
  uniqueSymbols: number;
  maxSubscriptions: number;
  marketSubscriptions: number;
  candlestickSubscriptions: number;
  liveQuoteSnapshots: number;
  liveCandleSeries: number;
}

const MAX_BUFFERED_BYTES = 1_048_576;
const MAX_CANDLE_RING = 1_000;
const MAX_TRADE_RING = 200;

function mergePrePost(
  existing: NormalizedPrePostQuote | null,
  push: NormalizedPushQuote,
  fallbackPrevClose: number | null,
): NormalizedPrePostQuote {
  const samePriceOrHigher = (cur: number | null, next: number | null, cmp: 'max' | 'min') => {
    if (next === null) return cur;
    if (cur === null) return next;
    return cmp === 'max' ? Math.max(cur, next) : Math.min(cur, next);
  };
  return {
    lastDone: push.lastDone,
    timestamp: push.timestamp,
    time: push.time,
    volume: (existing?.volume ?? 0) + push.currentVolume,
    turnover:
      existing?.turnover !== null && existing?.turnover !== undefined && push.currentTurnover !== null
        ? existing.turnover + push.currentTurnover
        : existing?.turnover ?? push.currentTurnover,
    high: samePriceOrHigher(existing?.high ?? null, push.lastDone, 'max'),
    low: samePriceOrHigher(existing?.low ?? null, push.lastDone, 'min'),
    prevClose: existing?.prevClose ?? fallbackPrevClose,
  };
}

function mergeCandleSeries(
  bars: NormalizedCandlestick[],
  incoming: NormalizedCandlestick,
): NormalizedCandlestick[] {
  if (bars.length === 0) return [incoming];
  const last = bars[bars.length - 1];
  if (incoming.time > last.time) {
    const next = [...bars, incoming];
    if (next.length > MAX_CANDLE_RING) next.splice(0, next.length - MAX_CANDLE_RING);
    return next;
  }
  if (incoming.time === last.time) {
    const next = bars.slice();
    next[next.length - 1] = incoming;
    return next;
  }
  // Out-of-order confirmed close for an immediately preceding bar right at boundary rollover.
  for (let i = bars.length - 2; i >= Math.max(0, bars.length - 5); i -= 1) {
    if (bars[i].time === incoming.time) {
      const next = bars.slice();
      next[i] = incoming;
      return next;
    }
  }
  return bars;
}

function sortAndTrimCandles(rows: NormalizedCandlestick[]): NormalizedCandlestick[] {
  const sorted = [...rows].sort((a, b) => a.time - b.time);
  return sorted.length > MAX_CANDLE_RING ? sorted.slice(-MAX_CANDLE_RING) : sorted;
}

export class SubscriptionHub {
  private readonly upstream: UpstreamQuoteClient;
  private readonly limiter: PriorityRateLimiter;
  private readonly maxSubscriptions: number;
  private readonly unsubGraceMs: number;
  private readonly now: () => number;

  private nextClientId = 1;
  private readonly clients = new Set<ClientSession>();
  private readonly marketSubs = new Map<string, MarketSubEntry>();
  private readonly candleSubs = new Map<string, CandleSubEntry>();

  private readonly liveQuotes = new Map<string, { quote: NormalizedQuote; updatedAt: number }>();
  private readonly liveCandles = new Map<string, { session: SessionMode; bars: NormalizedCandlestick[] }>();
  private readonly liveDepth = new Map<string, NormalizedDepth>();
  private readonly liveTrades = new Map<string, NormalizedTrade[]>();
  private readonly liveBrokers = new Map<string, NormalizedBrokers>();

  constructor(options: {
    upstream: UpstreamQuoteClient;
    limiter: PriorityRateLimiter;
    maxSubscriptions: number;
    unsubGraceMs: number;
    now?: () => number;
  }) {
    this.upstream = options.upstream;
    this.limiter = options.limiter;
    this.maxSubscriptions = options.maxSubscriptions;
    this.unsubGraceMs = options.unsubGraceMs;
    this.now = options.now ?? (() => Date.now());

    this.upstream.setListeners({
      onQuote: (event) => this.handleQuotePush(event),
      onCandlestick: (event) => this.handleCandlestickPush(event),
      onDepth: (event) => this.handleDepthPush(event),
      onTrades: (symbol, trades) => this.handleTradesPush(symbol, trades),
      onBrokers: (event) => this.handleBrokersPush(event),
    });
  }

  registerClient(ws: OutboundSocket): ClientSession {
    const session: ClientSession = {
      id: this.nextClientId++,
      ws,
      marketKeys: new Set(),
      candleKeys: new Set(),
    };
    this.clients.add(session);
    this.send(ws, {
      type: 'welcome',
      clientId: session.id,
      maxSubscriptions: this.maxSubscriptions,
      timestamp: new Date(this.now()).toISOString(),
    });
    return session;
  }

  removeClient(session: ClientSession): void {
    if (!this.clients.delete(session)) return;
    for (const key of [...session.marketKeys]) {
      session.marketKeys.delete(key);
      this.decrementMarketRef(key);
    }
    for (const key of [...session.candleKeys]) {
      session.candleKeys.delete(key);
      this.decrementCandleRef(key);
    }
  }

  async handleClientMessage(session: ClientSession, rawData: string): Promise<void> {
    let msg: Record<string, unknown>;
    try {
      const parsed = JSON.parse(rawData) as unknown;
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        throw new Error('Expected JSON object');
      }
      msg = parsed as Record<string, unknown>;
    } catch {
      this.sendError(session.ws, 'INVALID_JSON', 'Message must be a JSON object');
      return;
    }

    const action = typeof msg.action === 'string' ? msg.action.trim().toLowerCase() : '';
    try {
      switch (action) {
        case 'ping':
          this.send(session.ws, { type: 'pong', timestamp: new Date(this.now()).toISOString() });
          return;
        case 'subscribe':
          await this.handleSubscribe(session, msg);
          return;
        case 'unsubscribe':
          await this.handleUnsubscribe(session, msg);
          return;
        case 'subscribe_candlesticks':
          await this.handleSubscribeCandlesticks(session, msg);
          return;
        case 'unsubscribe_candlesticks':
          await this.handleUnsubscribeCandlesticks(session, msg);
          return;
        default:
          this.sendError(session.ws, 'UNKNOWN_ACTION', `Unsupported action "${String(msg.action ?? '')}"`);
      }
    } catch (err) {
      if (err instanceof HubError) {
        this.sendError(session.ws, err.code, err.message);
      } else {
        this.sendError(session.ws, 'INTERNAL_ERROR', err instanceof Error ? err.message : String(err));
      }
    }
  }

  getLiveQuote(symbol: string): { quote: NormalizedQuote; updatedAt: number } | undefined {
    const entry = this.marketSubs.get(`${symbol}:quote`);
    if (!entry) return undefined;
    return this.liveQuotes.get(symbol);
  }

  getLiveCandlesticks(
    symbol: string,
    period: PeriodKey,
    count: number,
    adjust: string,
    session: SessionMode,
  ): NormalizedCandlestick[] | undefined {
    if (adjust !== 'none') return undefined;
    const key = `${symbol}:${period}`;
    if (!this.candleSubs.has(key)) return undefined;
    const cached = this.liveCandles.get(key);
    if (!cached || cached.session !== session || cached.bars.length < count) return undefined;
    return cached.bars.slice(-count);
  }

  stats(): SubscriptionStats {
    return {
      connectedClients: this.clients.size,
      uniqueSymbols: this.activeUniqueSymbols().size,
      maxSubscriptions: this.maxSubscriptions,
      marketSubscriptions: this.marketSubs.size,
      candlestickSubscriptions: this.candleSubs.size,
      liveQuoteSnapshots: this.liveQuotes.size,
      liveCandleSeries: this.liveCandles.size,
    };
  }

  close(): void {
    for (const entry of this.marketSubs.values()) {
      if (entry.graceTimer) {
        clearTimeout(entry.graceTimer);
        entry.graceTimer = null;
      }
    }
    for (const entry of this.candleSubs.values()) {
      if (entry.graceTimer) {
        clearTimeout(entry.graceTimer);
        entry.graceTimer = null;
      }
    }
    this.marketSubs.clear();
    this.candleSubs.clear();
    for (const client of this.clients) {
      try {
        client.ws.close(1001, 'Server shutting down');
      } catch {
        // Ignore close errors during shutdown.
      }
    }
    this.clients.clear();
  }

  private activeUniqueSymbols(): Set<string> {
    const unique = new Set<string>();
    for (const entry of this.marketSubs.values()) unique.add(entry.symbol);
    for (const entry of this.candleSubs.values()) unique.add(entry.symbol);
    return unique;
  }

  private assertWithinSubscriptionLimit(newSymbols: string[]): void {
    const current = this.activeUniqueSymbols();
    let additions = 0;
    for (const sym of newSymbols) {
      if (!current.has(sym)) {
        current.add(sym);
        additions += 1;
      }
    }
    if (additions > 0 && current.size > this.maxSubscriptions) {
      throw new HubError(
        429,
        'SUBSCRIPTION_LIMIT_REACHED',
        `Active subscriptions (${current.size}) would exceed limit (${this.maxSubscriptions})`,
      );
    }
  }

  private async handleSubscribe(session: ClientSession, msg: Record<string, unknown>): Promise<void> {
    const rawSymbols = msg.symbols;
    if (!Array.isArray(rawSymbols) && typeof rawSymbols !== 'string') {
      throw new HubError(400, 'MISSING_SYMBOLS', 'symbols must be a non-empty array or comma string');
    }
    const symbols = normalizeSymbols(rawSymbols as string[] | string, this.maxSubscriptions);
    const channels = parseChannels(msg.channels);

    this.assertWithinSubscriptionLimit(symbols);

    const newlyActivatedByChannel = new Map<SubscribeChannel, string[]>();
    const newlyActivatedQuoteSymbols: string[] = [];
    const addedSessionKeys: string[] = [];
    const createdSubs: string[] = [];
    const incrementedSubs: string[] = [];

    for (const channel of channels) {
      for (const symbol of symbols) {
        const key = `${symbol}:${channel}`;
        if (session.marketKeys.has(key)) continue;
        session.marketKeys.add(key);
        addedSessionKeys.push(key);

        let entry = this.marketSubs.get(key);
        if (!entry) {
          entry = { symbol, channel, refCount: 1, graceTimer: null };
          this.marketSubs.set(key, entry);
          createdSubs.push(key);
          const list = newlyActivatedByChannel.get(channel) ?? [];
          list.push(symbol);
          newlyActivatedByChannel.set(channel, list);
          if (channel === 'quote') newlyActivatedQuoteSymbols.push(symbol);
        } else {
          if (entry.graceTimer) {
            clearTimeout(entry.graceTimer);
            entry.graceTimer = null;
          }
          entry.refCount += 1;
          incrementedSubs.push(key);
        }
      }
    }

    try {
      for (const [channel, syms] of newlyActivatedByChannel) {
        await this.limiter.schedule(() => this.upstream.subscribe(syms, [channel]), {
          priority: 'high',
          label: `ws.subscribe.${channel}`,
        });
      }
    } catch (err) {
      for (const key of addedSessionKeys) session.marketKeys.delete(key);
      for (const key of createdSubs) this.marketSubs.delete(key);
      for (const key of incrementedSubs) {
        const entry = this.marketSubs.get(key);
        if (entry && entry.refCount > 1) entry.refCount -= 1;
      }
      throw err;
    }

    if (channels.includes('quote')) {
      const missingSnapshot = newlyActivatedQuoteSymbols.filter((s) => !this.liveQuotes.has(s));
      if (missingSnapshot.length > 0) {
        try {
          const snapshots = await this.limiter.schedule(() => this.upstream.quote(missingSnapshot), {
            priority: 'high',
            label: 'ws.seed_quote',
          });
          const stamp = this.now();
          for (const snap of snapshots) {
            this.liveQuotes.set(snap.symbol, { quote: snap, updatedAt: stamp });
          }
        } catch {
          // Non-fatal: real-time pushes will arrive shortly.
        }
      }
    }

    this.send(session.ws, {
      type: 'ack',
      action: 'subscribe',
      symbols,
      channels,
    });

    if (channels.includes('quote')) {
      for (const symbol of symbols) {
        const snap = this.liveQuotes.get(symbol);
        if (snap) {
          this.send(session.ws, { type: 'quote_snapshot', symbol, data: snap.quote });
        }
      }
    }
    if (channels.includes('depth')) {
      for (const symbol of symbols) {
        const snap = this.liveDepth.get(symbol);
        if (snap) {
          this.send(session.ws, { type: 'depth', symbol, data: snap });
        }
      }
    }
  }

  private async handleUnsubscribe(session: ClientSession, msg: Record<string, unknown>): Promise<void> {
    const rawSymbols = msg.symbols;
    if (!Array.isArray(rawSymbols) && typeof rawSymbols !== 'string') {
      throw new HubError(400, 'MISSING_SYMBOLS', 'symbols must be a non-empty array or comma string');
    }
    const symbols = normalizeSymbols(rawSymbols as string[] | string, this.maxSubscriptions);
    const channels = parseChannels(msg.channels);

    for (const channel of channels) {
      for (const symbol of symbols) {
        const key = `${symbol}:${channel}`;
        if (!session.marketKeys.delete(key)) continue;
        this.decrementMarketRef(key);
      }
    }

    this.send(session.ws, {
      type: 'ack',
      action: 'unsubscribe',
      symbols,
      channels,
    });
  }

  private async handleSubscribeCandlesticks(
    session: ClientSession,
    msg: Record<string, unknown>,
  ): Promise<void> {
    const symbol = normalizeSymbol(String(msg.symbol ?? ''));
    const market = detectMarket(symbol);
    const period = parsePeriod(typeof msg.period === 'string' ? msg.period : undefined, '1m');
    const desiredSession = parseSessionMode(
      typeof msg.session === 'string' ? msg.session : undefined,
      market,
    );

    const key = `${symbol}:${period}`;
    this.assertWithinSubscriptionLimit([symbol]);

    let entry = this.candleSubs.get(key);
    const prevSession = entry?.session;
    const needsUpstreamCall = !entry || (entry.session !== 'all' && desiredSession === 'all');
    const effectiveSession = entry?.session === 'all' || desiredSession === 'all' ? 'all' : desiredSession;
    const addedToSession = !session.candleKeys.has(key);
    const createdEntry = addedToSession && !entry;

    if (addedToSession) {
      session.candleKeys.add(key);
      if (!entry) {
        entry = { symbol, period, session: effectiveSession, refCount: 1, graceTimer: null };
        this.candleSubs.set(key, entry);
      } else {
        if (entry.graceTimer) {
          clearTimeout(entry.graceTimer);
          entry.graceTimer = null;
        }
        entry.refCount += 1;
        entry.session = effectiveSession;
      }
    }

    if (needsUpstreamCall) {
      try {
        const initial = await this.limiter.schedule(
          () => this.upstream.subscribeCandlesticks(symbol, period, effectiveSession),
          { priority: 'high', label: 'ws.subscribe_candlesticks' },
        );
        this.liveCandles.set(key, {
          session: effectiveSession,
          bars: sortAndTrimCandles(initial),
        });
      } catch (err) {
        if (addedToSession) {
          session.candleKeys.delete(key);
          if (createdEntry) {
            this.candleSubs.delete(key);
          } else if (entry) {
            entry.refCount = Math.max(1, entry.refCount - 1);
            if (prevSession) entry.session = prevSession;
          }
        }
        throw err;
      }
    }

    this.send(session.ws, {
      type: 'ack',
      action: 'subscribe_candlesticks',
      symbol,
      period,
      session: effectiveSession,
    });

    const cached = this.liveCandles.get(key);
    if (cached && cached.bars.length > 0) {
      this.send(session.ws, {
        type: 'candlesticks_snapshot',
        symbol,
        period,
        session: cached.session,
        candlesticks: cached.bars,
      });
    }
  }

  private async handleUnsubscribeCandlesticks(
    session: ClientSession,
    msg: Record<string, unknown>,
  ): Promise<void> {
    const symbol = normalizeSymbol(String(msg.symbol ?? ''));
    const period = parsePeriod(typeof msg.period === 'string' ? msg.period : undefined, '1m');
    const key = `${symbol}:${period}`;

    if (session.candleKeys.delete(key)) {
      this.decrementCandleRef(key);
    }

    this.send(session.ws, {
      type: 'ack',
      action: 'unsubscribe_candlesticks',
      symbol,
      period,
    });
  }

  private decrementMarketRef(key: string): void {
    const entry = this.marketSubs.get(key);
    if (!entry) return;
    entry.refCount -= 1;
    if (entry.refCount > 0) return;

    const release = () => {
      const latest = this.marketSubs.get(key);
      if (!latest || latest.refCount > 0) return;
      this.marketSubs.delete(key);
      if (latest.channel === 'quote') this.liveQuotes.delete(latest.symbol);
      if (latest.channel === 'depth') this.liveDepth.delete(latest.symbol);
      if (latest.channel === 'trades') this.liveTrades.delete(latest.symbol);
      if (latest.channel === 'brokers') this.liveBrokers.delete(latest.symbol);
      void this.limiter
        .schedule(() => this.upstream.unsubscribe([latest.symbol], [latest.channel]), {
          priority: 'low',
          label: `ws.unsubscribe.${latest.channel}`,
        })
        .catch(() => {});
    };

    if (this.unsubGraceMs <= 0) {
      release();
      return;
    }
    entry.graceTimer = setTimeout(() => {
      entry.graceTimer = null;
      release();
    }, this.unsubGraceMs);
    entry.graceTimer.unref?.();
  }

  private decrementCandleRef(key: string): void {
    const entry = this.candleSubs.get(key);
    if (!entry) return;
    entry.refCount -= 1;
    if (entry.refCount > 0) return;

    const release = () => {
      const latest = this.candleSubs.get(key);
      if (!latest || latest.refCount > 0) return;
      this.candleSubs.delete(key);
      this.liveCandles.delete(key);
      void this.limiter
        .schedule(() => this.upstream.unsubscribeCandlesticks(latest.symbol, latest.period), {
          priority: 'low',
          label: 'ws.unsubscribe_candlesticks',
        })
        .catch(() => {});
    };

    if (this.unsubGraceMs <= 0) {
      release();
      return;
    }
    entry.graceTimer = setTimeout(() => {
      entry.graceTimer = null;
      release();
    }, this.unsubGraceMs);
    entry.graceTimer.unref?.();
  }

  private handleQuotePush(event: NormalizedPushQuote): void {
    const existing = this.liveQuotes.get(event.symbol)?.quote;
    if (existing) {
      if (event.tradeSession === 'Intraday') {
        if (event.time >= existing.time) {
          this.liveQuotes.set(event.symbol, {
            updatedAt: this.now(),
            quote: {
              ...existing,
              lastDone: event.lastDone ?? existing.lastDone,
              open: event.open ?? existing.open,
              high: event.high ?? existing.high,
              low: event.low ?? existing.low,
              volume: event.volume,
              turnover: event.turnover,
              timestamp: event.timestamp,
              time: event.time,
              tradeStatus: event.tradeStatus,
            },
          });
        }
      } else {
        const targetField =
          event.tradeSession === 'Pre'
            ? 'preMarketQuote'
            : event.tradeSession === 'Post'
              ? 'postMarketQuote'
              : 'overnightQuote';
        const curSessionQuote = existing[targetField];
        if (!curSessionQuote || curSessionQuote.time === null || event.time >= curSessionQuote.time) {
          this.liveQuotes.set(event.symbol, {
            updatedAt: this.now(),
            quote: {
              ...existing,
              [targetField]: mergePrePost(curSessionQuote, event, existing.prevClose),
            },
          });
        }
      }
    }

    const subKey = `${event.symbol}:quote`;
    this.broadcast(
      (client) => client.marketKeys.has(subKey),
      {
        type: 'quote',
        symbol: event.symbol,
        data: event,
      },
    );
  }

  private handleCandlestickPush(event: NormalizedPushCandlestick): void {
    const key = `${event.symbol}:${event.period}`;
    const existing = this.liveCandles.get(key);
    if (existing) {
      existing.bars = mergeCandleSeries(existing.bars, event.candlestick);
    }
    this.broadcast(
      (client) => client.candleKeys.has(key),
      {
        type: 'candlestick',
        symbol: event.symbol,
        period: event.period,
        isConfirmed: event.isConfirmed,
        candlestick: event.candlestick,
      },
    );
  }

  private handleDepthPush(event: NormalizedDepth): void {
    this.liveDepth.set(event.symbol, event);
    const subKey = `${event.symbol}:depth`;
    this.broadcast(
      (client) => client.marketKeys.has(subKey),
      { type: 'depth', symbol: event.symbol, data: event },
    );
  }

  private handleTradesPush(symbol: string, trades: NormalizedTrade[]): void {
    if (trades.length > 0) {
      const prev = this.liveTrades.get(symbol) ?? [];
      const merged = [...prev, ...trades];
      this.liveTrades.set(symbol, merged.length > MAX_TRADE_RING ? merged.slice(-MAX_TRADE_RING) : merged);
    }
    const subKey = `${symbol}:trades`;
    this.broadcast(
      (client) => client.marketKeys.has(subKey),
      { type: 'trades', symbol, trades },
    );
  }

  private handleBrokersPush(event: NormalizedBrokers): void {
    this.liveBrokers.set(event.symbol, event);
    const subKey = `${event.symbol}:brokers`;
    this.broadcast(
      (client) => client.marketKeys.has(subKey),
      { type: 'brokers', symbol: event.symbol, data: event },
    );
  }

  private broadcast(predicate: (client: ClientSession) => boolean, payload: unknown): void {
    const serialized = JSON.stringify(payload);
    for (const client of this.clients) {
      if (predicate(client)) {
        this.sendRaw(client.ws, serialized);
      }
    }
  }

  private send(ws: OutboundSocket, payload: unknown): void {
    this.sendRaw(ws, JSON.stringify(payload));
  }

  private sendError(ws: OutboundSocket, code: string, message: string): void {
    this.send(ws, { type: 'error', code, message });
  }

  private sendRaw(ws: OutboundSocket, serialized: string): void {
    if (ws.readyState !== ws.OPEN) return;
    if (ws.bufferedAmount > MAX_BUFFERED_BYTES) return;
    try {
      ws.send(serialized);
    } catch {
      // Ignore send failures on closing sockets.
    }
  }
}
