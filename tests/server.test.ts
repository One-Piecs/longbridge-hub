import test from 'node:test';
import assert from 'node:assert/strict';
import { WebSocket } from 'ws';
import type { HubConfig } from '../src/config.js';
import { MarketGateway } from '../src/gateway.js';
import { HubServer } from '../src/server.js';
import {
  HubError,
  type NormalizedCandlestick,
  type NormalizedQuote,
  type NormalizedStaticInfo,
  type UpstreamListeners,
  type UpstreamMeta,
  type UpstreamQuoteClient,
} from '../src/types.js';

function makeConfig(overrides: Partial<HubConfig> = {}): HubConfig {
  return {
    hosts: ['127.0.0.1'],
    port: 0,
    apiToken: 'secret-hub-token',
    ratePerSec: 100,
    rateBurst: 20,
    maxConcurrent: 4,
    maxQueue: 100,
    maxSubscriptions: 480,
    unsubGraceMs: 0,
    quoteTtlMs: 2500,
    staticTtlMs: 60_000,
    authMode: 'auto',
    oauthConfigPath: '/tmp/nonexistent-oauth.json',
    oauthClientId: undefined,
    oauthCallbackPort: 60355,
    appKey: undefined,
    appSecret: undefined,
    accessToken: undefined,
    pushCandlestickMode: 'realtime',
    language: 'zh-CN',
    ...overrides,
  };
}

function createMockUpstream(options: { meta?: UpstreamMeta; failHistory301607?: boolean } = {}) {
  let listeners: UpstreamListeners = {};
  let quoteCalls = 0;
  let staticCalls = 0;
  let candlestickCalls = 0;
  let historyCalls = 0;

  const upstreamMeta: UpstreamMeta = options.meta ?? {
    ready: true,
    status: 'connected',
    authMode: 'oauth',
    memberId: 23332130,
    quoteLevel: 'US_QBBO',
    packages: [
      {
        key: 'US_QBBO_OpenAPI',
        name: 'LV1 Real-time Quotes (OpenAPI)',
        description: 'US quotes incl overnight',
        startAt: '2026-01-01T00:00:00.000Z',
        endAt: '2026-12-24T00:00:00.000Z',
      },
    ],
  };

  const client: UpstreamQuoteClient = {
    setListeners(l) {
      listeners = l;
    },
    async meta() {
      return upstreamMeta;
    },
    async quote(symbols): Promise<NormalizedQuote[]> {
      quoteCalls += 1;
      await new Promise((r) => setTimeout(r, 15));
      return symbols.map((symbol) => ({
        symbol,
        market: symbol.endsWith('.US') ? 'US' : symbol.endsWith('.HK') ? 'HK' : 'CN',
        lastDone: symbol === '700.HK' ? 405 : symbol === '600519.SH' ? 1520 : 230,
        prevClose: 220,
        open: 221,
        high: 235,
        low: 219,
        timestamp: '2026-11-25T14:30:00.000Z',
        time: 1795617000,
        volume: 10000,
        turnover: 2300000,
        tradeStatus: 'Normal',
        preMarketQuote: null,
        postMarketQuote: null,
        overnightQuote: null,
      }));
    },
    async staticInfo(symbols): Promise<NormalizedStaticInfo[]> {
      staticCalls += 1;
      return symbols.map((symbol) => ({
        symbol,
        market: symbol.endsWith('.US') ? 'US' : symbol.endsWith('.HK') ? 'HK' : 'CN',
        nameCn: symbol,
        nameEn: symbol,
        nameHk: symbol,
        exchange: symbol.endsWith('.HK') ? 'SEHK' : symbol.endsWith('.US') ? 'NASD' : 'SSE',
        currency: symbol.endsWith('.HK') ? 'HKD' : symbol.endsWith('.US') ? 'USD' : 'CNY',
        lotSize: 100,
        totalShares: 1_000_000,
        circulatingShares: 900_000,
        hkShares: 0,
        eps: 5,
        epsTtm: 5.2,
        bps: 20,
        dividendYield: 0.5,
        board: 'Main',
      }));
    },
    async candlesticks(symbol): Promise<NormalizedCandlestick[]> {
      candlestickCalls += 1;
      await new Promise((r) => setTimeout(r, 20));
      return [
        {
          time: 1795617000,
          timestamp: '2026-11-25T14:30:00.000Z',
          open: 100,
          high: 101,
          low: 99,
          close: 100.5,
          volume: 1000,
          turnover: 100500,
          session: symbol.endsWith('.US') ? 'Overnight' : 'Intraday',
        },
      ];
    },
    async historyCandlesticksByDate() {
      historyCalls += 1;
      if (options.failHistory301607) {
        throw new HubError(
          503,
          'HISTORY_QUOTA_EXCEEDED',
          'history candlestick symbol count out of limit, requested:0/limit:0 (301607)',
          301607,
        );
      }
      return [
        {
          time: 1795530600,
          timestamp: '2026-11-24T14:30:00.000Z',
          open: 98,
          high: 99,
          low: 97,
          close: 98.5,
          volume: 900,
          turnover: 88650,
          session: 'Intraday',
        },
      ];
    },
    async historyCandlesticksByOffset() {
      return [];
    },
    async depth(symbol) {
      return {
        symbol,
        market: symbol.endsWith('.HK') ? 'HK' : 'US',
        asks: [{ position: 1, price: 101, volume: 100, orderNum: 2 }],
        bids: [{ position: 1, price: 100, volume: 200, orderNum: 3 }],
        timestamp: '2026-11-25T14:30:00.000Z',
      };
    },
    async trades() {
      return [
        {
          price: 100.5,
          volume: 10,
          timestamp: '2026-11-25T14:30:00.000Z',
          time: 1795617000,
          tradeType: '',
          direction: 'Up',
          tradeSession: 'Intraday',
        },
      ];
    },
    async intraday() {
      return [
        {
          time: 1795617000,
          timestamp: '2026-11-25T14:30:00.000Z',
          price: 100.5,
          volume: 100,
          turnover: 10050,
          avgPrice: 100.2,
        },
      ];
    },
    async calcIndexes(symbols) {
      return symbols.map((symbol) => ({
        symbol,
        market: symbol.endsWith('.HK') ? 'HK' : symbol.endsWith('.US') ? 'US' : 'CN',
        lastDone: 100,
        changeValue: 1,
        changeRate: 0.01,
        volume: 1000,
        turnover: 100000,
        ytdChangeRate: 0.1,
        turnoverRate: 0.02,
        totalMarketValue: 1_000_000,
        capitalFlow: 5000,
        amplitude: 0.03,
        volumeRatio: 1.2,
        peTtmRatio: 20,
        pbRatio: 3,
        dividendRatioTtm: 1.5,
        fiveDayChangeRate: 0.02,
        tenDayChangeRate: 0.04,
        halfYearChangeRate: 0.15,
        fiveMinutesChangeRate: 0.001,
      }));
    },
    async tradingSession() {
      return [
        {
          market: 'US',
          sessions: [{ beginTime: '09:30:00', endTime: '16:00:00', tradeSession: 'Intraday' }],
        },
      ];
    },
    async tradingDays(market) {
      return { market, tradingDays: ['2026-11-25'], halfTradingDays: [] };
    },
    async subscribe() {},
    async unsubscribe() {},
    async subscribeCandlesticks(symbol): Promise<NormalizedCandlestick[]> {
      return [
        {
          time: 1795617000,
          timestamp: '2026-11-25T14:30:00.000Z',
          open: 150,
          high: 151,
          low: 149,
          close: 150.5,
          volume: 800,
          turnover: 120400,
          session: symbol.endsWith('.US') ? 'Overnight' : 'Intraday',
        },
      ];
    },
    async unsubscribeCandlesticks() {},
  };

  return {
    client,
    getListeners: () => listeners,
    getCounts: () => ({ quoteCalls, staticCalls, candlestickCalls, historyCalls }),
  };
}

test('HubServer enforces auth, coalesces concurrent US/HK/CN requests, isolates 301607, and streams WS', async () => {
  const mock = createMockUpstream({ failHistory301607: true });
  const config = makeConfig();
  const gateway = new MarketGateway({ upstream: mock.client, config });
  const server = new HubServer({ gateway, config });
  const [{ port }] = await server.start();
  const baseUrl = `http://127.0.0.1:${port}`;
  const authHeader = { Authorization: 'Bearer secret-hub-token' };

  try {
    // 1. /health is accessible and healthy
    const healthRes = await fetch(`${baseUrl}/health`);
    assert.equal(healthRes.status, 200);
    const health = (await healthRes.json()) as { status: string; upstream: UpstreamMeta };
    assert.equal(health.status, 'ok');
    assert.equal(health.upstream.memberId, 23332130);

    // 2. Bearer auth check on /v1/*
    const unauth = await fetch(`${baseUrl}/v1/quote?symbols=AAPL.US`);
    assert.equal(unauth.status, 401);

    // 3. Concurrent /v1/quote micro-batching across US, HK (00700.HK -> 700.HK), and CN
    const [q1Res, q2Res] = await Promise.all([
      fetch(`${baseUrl}/v1/quote?symbols=AAPL.US,00700.HK`, { headers: authHeader }),
      fetch(`${baseUrl}/v1/quote?symbols=700.HK,600519.SH`, { headers: authHeader }),
    ]);
    assert.equal(q1Res.status, 200);
    assert.equal(q2Res.status, 200);
    const q1 = (await q1Res.json()) as { quotes: NormalizedQuote[]; coalesced: boolean };
    const q2 = (await q2Res.json()) as { quotes: NormalizedQuote[]; coalesced: boolean };
    assert.deepEqual(
      q1.quotes.map((x) => x.symbol),
      ['AAPL.US', '700.HK'],
    );
    assert.deepEqual(
      q2.quotes.map((x) => x.symbol),
      ['700.HK', '600519.SH'],
    );
    assert.equal(q1.coalesced, true);
    assert.equal(mock.getCounts().quoteCalls, 1);

    // 4. Static cache hit
    await fetch(`${baseUrl}/v1/static?symbols=00700.HK,600519.SH`, { headers: authHeader });
    const staticSecond = (await (
      await fetch(`${baseUrl}/v1/static?symbols=700.HK,600519.SH`, { headers: authHeader })
    ).json()) as { cacheHitCount: number };
    assert.equal(staticSecond.cacheHitCount, 2);
    assert.equal(mock.getCounts().staticCalls, 1);

    // 5. Concurrent /v1/kline Singleflight deduplication
    const [k1Res, k2Res] = await Promise.all([
      fetch(`${baseUrl}/v1/kline?symbol=AAPL.US&period=1m&count=1`, { headers: authHeader }),
      fetch(`${baseUrl}/v1/kline?symbol=AAPL.US&period=1m&count=1`, { headers: authHeader }),
    ]);
    assert.equal(k1Res.status, 200);
    assert.equal(k2Res.status, 200);
    assert.equal(mock.getCounts().candlestickCalls, 1);

    // 6. 301607 history error triggers cached 503 guard without breaking live quote/kline
    const h1 = await fetch(
      `${baseUrl}/v1/kline/history?symbol=AAPL.US&period=1d&start=2026-11-20&end=2026-11-25`,
      { headers: authHeader },
    );
    assert.equal(h1.status, 503);
    const h2 = await fetch(
      `${baseUrl}/v1/kline/history?symbol=700.HK&period=1d&start=2026-11-20&end=2026-11-25`,
      { headers: authHeader },
    );
    assert.equal(h2.status, 503);
    assert.equal(mock.getCounts().historyCalls, 1); // Second call short-circuited by guard

    const liveAfterHistory = await fetch(`${baseUrl}/v1/kline?symbol=AAPL.US&period=1m&count=1`, {
      headers: authHeader,
    });
    assert.equal(liveAfterHistory.status, 200);

    // 7. Depth, Trades, Intraday, CalcIndexes, TradingSession, TradingDays
    const [depthRes, tradesRes, intraRes, idxRes, sessRes, daysRes] = await Promise.all([
      fetch(`${baseUrl}/v1/depth?symbol=700.HK`, { headers: authHeader }),
      fetch(`${baseUrl}/v1/trades?symbol=AAPL.US&count=5`, { headers: authHeader }),
      fetch(`${baseUrl}/v1/intraday?symbol=600519.SH`, { headers: authHeader }),
      fetch(`${baseUrl}/v1/calc-indexes?symbols=700.HK,600519.SH`, { headers: authHeader }),
      fetch(`${baseUrl}/v1/trading-session`, { headers: authHeader }),
      fetch(`${baseUrl}/v1/trading-days?market=HK&begin=2026-11-01&end=2026-11-30`, { headers: authHeader }),
    ]);
    assert.equal(depthRes.status, 200);
    assert.equal(tradesRes.status, 200);
    assert.equal(intraRes.status, 200);
    assert.equal(idxRes.status, 200);
    assert.equal(sessRes.status, 200);
    assert.equal(daysRes.status, 200);

    // 8. WebSocket auth rejection + live streaming + candlestick buffer hit
    await assert.rejects(
      new Promise((resolve, reject) => {
        const badWs = new WebSocket(`ws://127.0.0.1:${port}/v1/stream?token=wrong`);
        badWs.once('error', reject);
        badWs.once('open', resolve);
      }),
    );

    const wsMessages: Array<Record<string, unknown>> = [];
    const ws = new WebSocket(`ws://127.0.0.1:${port}/v1/stream?token=secret-hub-token`);
    ws.on('message', (buf) => {
      wsMessages.push(JSON.parse(buf.toString('utf8')));
    });
    await new Promise<void>((resolve, reject) => {
      ws.once('open', () => resolve());
      ws.once('error', reject);
    });

    ws.send(JSON.stringify({ action: 'subscribe', symbols: ['AAPL.US', '00700.HK'], channels: ['quote'] }));
    ws.send(JSON.stringify({ action: 'subscribe_candlesticks', symbol: 'NVDA.US', period: '1m', session: 'all' }));

    await new Promise((r) => setTimeout(r, 60));

    // HTTP /v1/kline should now read directly from live WS candlestick buffer ('stream')
    const streamKline = (await (
      await fetch(`${baseUrl}/v1/kline?symbol=NVDA.US&period=1m&count=1&session=all`, {
        headers: authHeader,
      })
    ).json()) as { source: string; candles: NormalizedCandlestick[] };
    assert.equal(streamKline.source, 'stream');
    assert.equal(streamKline.candles[0].close, 150.5);

    mock.getListeners().onQuote?.({
      symbol: '700.HK',
      market: 'HK',
      lastDone: 406.2,
      open: 400,
      high: 407,
      low: 399,
      timestamp: '2026-11-25T14:31:00.000Z',
      time: 1795617060,
      volume: 20000,
      turnover: 8000000,
      tradeStatus: 'Normal',
      tradeSession: 'Intraday',
      currentVolume: 500,
      currentTurnover: 203100,
    });
    await new Promise((r) => setTimeout(r, 30));

    assert.ok(wsMessages.some((m) => m.type === 'welcome'));
    assert.ok(wsMessages.some((m) => m.type === 'quote_snapshot' && m.symbol === '700.HK'));
    assert.ok(wsMessages.some((m) => m.type === 'quote' && m.symbol === '700.HK'));
    assert.ok(wsMessages.some((m) => m.type === 'candlesticks_snapshot' && m.symbol === 'NVDA.US'));

    ws.close();
    await new Promise((r) => setTimeout(r, 20));
  } finally {
    await server.stop();
  }
});

test('HubServer starts in auth_required degraded mode without crashing when upstream has no token', async () => {
  const mock = createMockUpstream({
    meta: {
      ready: false,
      status: 'auth_required',
      authMode: 'none',
      reason: 'OAuth not configured; run npm run auth',
      packages: [],
    },
  });
  const config = makeConfig({ apiToken: undefined });
  const gateway = new MarketGateway({ upstream: mock.client, config });
  const server = new HubServer({ gateway, config });
  const [{ port }] = await server.start();

  try {
    const res = await fetch(`http://127.0.0.1:${port}/health`);
    assert.equal(res.status, 200);
    const body = (await res.json()) as { status: string; authRequired: boolean };
    assert.equal(body.status, 'auth_required');
    assert.equal(body.authRequired, true);
  } finally {
    await server.stop();
  }
});
