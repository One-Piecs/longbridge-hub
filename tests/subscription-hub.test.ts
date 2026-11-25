import test from 'node:test';
import assert from 'node:assert/strict';
import { PriorityRateLimiter } from '../src/rate-limiter.js';
import { SubscriptionHub, type OutboundSocket } from '../src/subscription-hub.js';
import {
  HubError,
  type NormalizedCandlestick,
  type NormalizedQuote,
  type UpstreamListeners,
  type UpstreamQuoteClient,
} from '../src/types.js';

function createFakeSocket() {
  const sent: unknown[] = [];
  let closed = false;
  const socket: OutboundSocket = {
    OPEN: 1,
    get readyState() {
      return closed ? 3 : 1;
    },
    bufferedAmount: 0,
    send(data: string) {
      sent.push(JSON.parse(data));
    },
    close() {
      closed = true;
    },
  };
  return { socket, sent };
}

function createStubUpstream() {
  let listeners: UpstreamListeners = {};
  const subscribeCalls: Array<{ symbols: string[]; channels: string[] }> = [];
  const unsubscribeCalls: Array<{ symbols: string[]; channels: string[] }> = [];
  const subCandleCalls: Array<{ symbol: string; period: string; session: string }> = [];
  const unsubCandleCalls: Array<{ symbol: string; period: string }> = [];
  let shouldFailSubscribe = false;

  const client: UpstreamQuoteClient = {
    setListeners(l) {
      listeners = l;
    },
    async meta() {
      return { ready: true, status: 'connected', authMode: 'oauth', packages: [] };
    },
    async quote(symbols): Promise<NormalizedQuote[]> {
      return symbols.map((symbol) => ({
        symbol,
        market: symbol.endsWith('.US') ? 'US' : symbol.endsWith('.HK') ? 'HK' : 'CN',
        lastDone: 100,
        prevClose: 99,
        open: 99.5,
        high: 101,
        low: 98.5,
        timestamp: '2026-11-25T14:30:00.000Z',
        time: 1795617000,
        volume: 1000,
        turnover: 100000,
        tradeStatus: 'Normal',
        preMarketQuote: null,
        postMarketQuote: null,
        overnightQuote: null,
      }));
    },
    async staticInfo() {
      return [];
    },
    async candlesticks() {
      return [];
    },
    async historyCandlesticksByDate() {
      return [];
    },
    async historyCandlesticksByOffset() {
      return [];
    },
    async depth(symbol) {
      return { symbol, market: 'US', asks: [], bids: [], timestamp: '2026-11-25T14:30:00.000Z' };
    },
    async trades() {
      return [];
    },
    async intraday() {
      return [];
    },
    async calcIndexes() {
      return [];
    },
    async tradingSession() {
      return [];
    },
    async tradingDays() {
      return { market: 'US', tradingDays: [], halfTradingDays: [] };
    },
    async subscribe(symbols, channels) {
      if (shouldFailSubscribe) throw new HubError(503, 'AUTH_REQUIRED', 'not logged in');
      subscribeCalls.push({ symbols, channels });
    },
    async unsubscribe(symbols, channels) {
      unsubscribeCalls.push({ symbols, channels });
    },
    async subscribeCandlesticks(symbol, period, session): Promise<NormalizedCandlestick[]> {
      subCandleCalls.push({ symbol, period, session });
      return [
        {
          time: 1795617000,
          timestamp: '2026-11-25T14:30:00.000Z',
          open: 100,
          high: 101,
          low: 99,
          close: 100.5,
          volume: 500,
          turnover: 50000,
          session: 'Intraday',
        },
      ];
    },
    async unsubscribeCandlesticks(symbol, period) {
      unsubCandleCalls.push({ symbol, period });
    },
  };

  return {
    client,
    getListeners: () => listeners,
    subscribeCalls,
    unsubscribeCalls,
    subCandleCalls,
    unsubCandleCalls,
    setFailSubscribe: (v: boolean) => {
      shouldFailSubscribe = v;
    },
  };
}

test('SubscriptionHub manages refcounts, grace-period unsubscribe, and session quote merging', async () => {
  const upstream = createStubUpstream();
  const limiter = new PriorityRateLimiter({ ratePerSec: 50, burst: 10, maxConcurrent: 4, maxQueueSize: 50 });
  const hub = new SubscriptionHub({
    upstream: upstream.client,
    limiter,
    maxSubscriptions: 5,
    unsubGraceMs: 40,
  });

  const c1 = createFakeSocket();
  const c2 = createFakeSocket();
  const s1 = hub.registerClient(c1.socket);
  const s2 = hub.registerClient(c2.socket);

  await hub.handleClientMessage(s1, JSON.stringify({ action: 'subscribe', symbols: ['AAPL.US', '00700.HK'] }));
  await hub.handleClientMessage(s2, JSON.stringify({ action: 'subscribe', symbols: ['AAPL.US'] }));

  assert.equal(upstream.subscribeCalls.length, 1);
  assert.deepEqual(upstream.subscribeCalls[0].symbols, ['AAPL.US', '700.HK']);

  // Simulate overnight push quote update on AAPL.US
  upstream.getListeners().onQuote?.({
    symbol: 'AAPL.US',
    market: 'US',
    lastDone: 102.5,
    open: 100,
    high: 103,
    low: 99,
    timestamp: '2026-11-25T05:00:00.000Z',
    time: 1795582800,
    volume: 1200,
    turnover: 123000,
    tradeStatus: 'Normal',
    tradeSession: 'Overnight',
    currentVolume: 200,
    currentTurnover: 20500,
  });

  const liveAapl = hub.getLiveQuote('AAPL.US');
  assert.equal(liveAapl?.quote.overnightQuote?.lastDone, 102.5);
  assert.equal(liveAapl?.quote.overnightQuote?.volume, 200);
  assert.equal(liveAapl?.quote.lastDone, 100); // Intraday lastDone preserved

  // Remove client 2: refCount for AAPL.US drops to 1 -> should NOT unsubscribe
  hub.removeClient(s2);
  await new Promise((r) => setTimeout(r, 60));
  assert.equal(upstream.unsubscribeCalls.length, 0);

  // Remove client 1: refCount hits 0 -> after grace period, upstream unsubscribes
  hub.removeClient(s1);
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(upstream.unsubscribeCalls.length, 2);

  hub.close();
  limiter.close();
});

test('SubscriptionHub candlestick ring buffer updates current, new, and out-of-order confirmed bars', async () => {
  const upstream = createStubUpstream();
  const limiter = new PriorityRateLimiter({ ratePerSec: 50, burst: 10, maxConcurrent: 4, maxQueueSize: 50 });
  const hub = new SubscriptionHub({
    upstream: upstream.client,
    limiter,
    maxSubscriptions: 5,
    unsubGraceMs: 0,
  });

  const c1 = createFakeSocket();
  const s1 = hub.registerClient(c1.socket);

  await hub.handleClientMessage(
    s1,
    JSON.stringify({ action: 'subscribe_candlesticks', symbol: 'NVDA.US', period: '1m', session: 'all' }),
  );

  // Next minute bar opens
  upstream.getListeners().onCandlestick?.({
    symbol: 'NVDA.US',
    market: 'US',
    period: '1m',
    isConfirmed: false,
    candlestick: {
      time: 1795617060,
      timestamp: '2026-11-25T14:31:00.000Z',
      open: 100.5,
      high: 101.2,
      low: 100.4,
      close: 101.1,
      volume: 120,
      turnover: 12100,
      session: 'Intraday',
    },
  });

  // Out-of-order confirmed update arrives for the 14:30 bar right after 14:31 opened
  upstream.getListeners().onCandlestick?.({
    symbol: 'NVDA.US',
    market: 'US',
    period: '1m',
    isConfirmed: true,
    candlestick: {
      time: 1795617000,
      timestamp: '2026-11-25T14:30:00.000Z',
      open: 100,
      high: 101,
      low: 99,
      close: 100.8,
      volume: 550,
      turnover: 55000,
      session: 'Intraday',
    },
  });

  const bars = hub.getLiveCandlesticks('NVDA.US', '1m', 2, 'none', 'all');
  assert.equal(bars?.length, 2);
  assert.equal(bars?.[0].close, 100.8);
  assert.equal(bars?.[0].volume, 550);
  assert.equal(bars?.[1].time, 1795617060);

  // Verify rollback if upstream subscribe fails
  upstream.setFailSubscribe(true);
  await hub.handleClientMessage(s1, JSON.stringify({ action: 'subscribe', symbols: ['TSLA.US'] }));
  assert.equal(hub.stats().marketSubscriptions, 0);

  hub.close();
  limiter.close();
});
