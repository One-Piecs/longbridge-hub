import crypto from 'node:crypto';
import http, { type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { Duplex } from 'node:stream';
import { WebSocketServer, type WebSocket } from 'ws';
import type { HubConfig } from './config.js';
import type { MarketGateway } from './gateway.js';
import {
  detectMarket,
  normalizeSymbol,
  normalizeSymbols,
  parseAdjustMode,
  parseCalcIndexes,
  parseDateParam,
  parseMarketParam,
  parseOptionalDateParam,
  parseOptionalDatetimeParam,
  parsePeriod,
  parsePositiveInt,
  parseSessionMode,
} from './symbols.js';
import { HubError, type Priority } from './types.js';

export interface BoundServerAddress {
  host: string;
  port: number;
}

export class HubServer {
  private readonly gateway: MarketGateway;
  private readonly config: HubConfig;
  private readonly servers: Server[] = [];
  private readonly wss: WebSocketServer;
  private readonly tokenDigest: Buffer | null;
  private readonly boundAddresses: BoundServerAddress[] = [];
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private readonly aliveSockets = new WeakMap<WebSocket, boolean>();

  constructor(options: { gateway: MarketGateway; config: HubConfig }) {
    this.gateway = options.gateway;
    this.config = options.config;
    this.tokenDigest = options.config.apiToken
      ? crypto.createHash('sha256').update(options.config.apiToken).digest()
      : null;

    this.wss = new WebSocketServer({ noServer: true, maxPayload: 256 * 1024 });
    this.wss.on('connection', (ws) => this.handleWsConnection(ws));
  }

  async start(): Promise<BoundServerAddress[]> {
    for (const host of this.config.hosts) {
      const server = http.createServer((req, res) => {
        void this.handleHttpRequest(req, res);
      });
      server.on('upgrade', (req, socket, head) => {
        this.handleUpgrade(req, socket, head);
      });

      const actualPort = await new Promise<number>((resolve, reject) => {
        server.once('error', reject);
        server.listen(this.config.port, host, () => {
          server.removeListener('error', reject);
          const addr = server.address();
          resolve(typeof addr === 'object' && addr ? addr.port : this.config.port);
        });
      });

      this.servers.push(server);
      this.boundAddresses.push({ host, port: actualPort });
    }

    this.heartbeatTimer = setInterval(() => {
      for (const client of this.wss.clients) {
        if (this.aliveSockets.get(client) === false) {
          client.terminate();
          continue;
        }
        this.aliveSockets.set(client, false);
        try {
          client.ping();
        } catch {
          // Ignore ping failure on closing socket.
        }
      }
    }, 25_000);
    this.heartbeatTimer.unref?.();

    return [...this.boundAddresses];
  }

  addresses(): BoundServerAddress[] {
    return [...this.boundAddresses];
  }

  async stop(): Promise<void> {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    this.gateway.close();
    await new Promise<void>((resolve) => {
      this.wss.close(() => resolve());
    });
    await Promise.all(
      this.servers.map(
        (srv) =>
          new Promise<void>((resolve) => {
            srv.close(() => resolve());
          }),
      ),
    );
    this.servers.length = 0;
    this.boundAddresses.length = 0;
  }

  private verifyToken(candidate: string | undefined): boolean {
    if (!this.tokenDigest) return true;
    if (!candidate) return false;
    const candidateDigest = crypto.createHash('sha256').update(candidate).digest();
    return crypto.timingSafeEqual(this.tokenDigest, candidateDigest);
  }

  private extractHttpToken(req: IncomingMessage): string | undefined {
    const auth = req.headers.authorization;
    if (typeof auth === 'string' && auth.startsWith('Bearer ')) {
      return auth.slice(7).trim();
    }
    return undefined;
  }

  private parseUrl(req: IncomingMessage): URL {
    return new URL(req.url ?? '/', `http://${req.headers.host ?? '127.0.0.1'}`);
  }

  private readPriority(req: IncomingMessage, url: URL): Priority {
    const header = typeof req.headers['x-priority'] === 'string' ? req.headers['x-priority'] : undefined;
    const query = url.searchParams.get('priority') ?? undefined;
    const raw = (header ?? query ?? 'high').trim().toLowerCase();
    return raw === 'low' ? 'low' : 'high';
  }

  private handleUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer): void {
    const url = this.parseUrl(req);
    if (url.pathname !== '/v1/stream') {
      socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
      socket.destroy();
      return;
    }
    const token = this.extractHttpToken(req) ?? (url.searchParams.get('token')?.trim() || undefined);
    if (!this.verifyToken(token)) {
      socket.write('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n');
      socket.destroy();
      return;
    }
    this.wss.handleUpgrade(req, socket, head, (ws) => {
      this.wss.emit('connection', ws, req);
    });
  }

  private handleWsConnection(ws: WebSocket): void {
    this.aliveSockets.set(ws, true);
    ws.on('pong', () => {
      this.aliveSockets.set(ws, true);
    });
    const session = this.gateway.subscriptions.registerClient(ws);
    ws.on('message', (data) => {
      const text = typeof data === 'string' ? data : data.toString('utf8');
      void this.gateway.subscriptions.handleClientMessage(session, text);
    });
    ws.on('close', () => {
      this.gateway.subscriptions.removeClient(session);
    });
    ws.on('error', () => {
      this.gateway.subscriptions.removeClient(session);
    });
  }

  private async handleHttpRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    try {
      const method = (req.method ?? 'GET').toUpperCase();
      if (method !== 'GET' && method !== 'HEAD') {
        this.sendJson(res, 405, { error: { code: 'METHOD_NOT_ALLOWED', message: 'Only GET and HEAD are supported' } });
        return;
      }

      const url = this.parseUrl(req);
      if (url.pathname === '/health') {
        const health = await this.gateway.getHealth();
        this.sendJson(res, 200, health, method === 'HEAD');
        return;
      }

      if (url.pathname.startsWith('/v1/') && !this.verifyToken(this.extractHttpToken(req))) {
        this.sendJson(res, 401, {
          error: { code: 'UNAUTHORIZED', message: 'Valid Bearer token required' },
        });
        return;
      }

      const priority = this.readPriority(req, url);

      switch (url.pathname) {
        case '/v1/meta': {
          const meta = await this.gateway.getMeta();
          this.sendJson(res, 200, meta, method === 'HEAD');
          return;
        }
        case '/v1/quote': {
          const symbols = normalizeSymbols(url.searchParams.get('symbols') ?? '');
          const data = await this.gateway.getQuotes(symbols, priority);
          this.sendJson(res, 200, data, method === 'HEAD');
          return;
        }
        case '/v1/static': {
          const symbols = normalizeSymbols(url.searchParams.get('symbols') ?? '');
          const data = await this.gateway.getStaticInfo(symbols, priority);
          this.sendJson(res, 200, data, method === 'HEAD');
          return;
        }
        case '/v1/kline': {
          const symbol = normalizeSymbol(url.searchParams.get('symbol') ?? '');
          const market = detectMarket(symbol);
          const period = parsePeriod(url.searchParams.get('period') ?? undefined, '1m');
          const count = parsePositiveInt(
            url.searchParams.get('count') ?? undefined,
            200,
            1,
            1000,
            'count',
          );
          const adjust = parseAdjustMode(url.searchParams.get('adjust') ?? undefined);
          const session = parseSessionMode(url.searchParams.get('session') ?? undefined, market);
          const data = await this.gateway.getCandlesticks({
            symbol,
            period,
            count,
            adjust,
            session,
            priority,
          });
          this.sendJson(res, 200, { symbol, market, period, adjust, session, ...data }, method === 'HEAD');
          return;
        }
        case '/v1/kline/history': {
          const symbol = normalizeSymbol(url.searchParams.get('symbol') ?? '');
          const market = detectMarket(symbol);
          const period = parsePeriod(url.searchParams.get('period') ?? undefined, '1d');
          const adjust = parseAdjustMode(url.searchParams.get('adjust') ?? undefined);
          const session = parseSessionMode(url.searchParams.get('session') ?? undefined, market);
          const start = parseOptionalDateParam(url.searchParams.get('start') ?? undefined, 'start');
          const end = parseOptionalDateParam(url.searchParams.get('end') ?? undefined, 'end');
          const datetime = parseOptionalDatetimeParam(
            url.searchParams.get('datetime') ?? undefined,
            'datetime',
          );
          const modeParam = url.searchParams.get('mode')?.trim().toLowerCase();
          const mode: 'date' | 'offset' =
            modeParam === 'offset'
              ? 'offset'
              : modeParam === 'date'
                ? 'date'
                : start || end
                  ? 'date'
                  : 'offset';
          const forwardRaw = (url.searchParams.get('forward') ?? 'false').trim().toLowerCase();
          if (forwardRaw !== 'true' && forwardRaw !== 'false') {
            throw new HubError(400, 'INVALID_BOOLEAN', 'forward must be true or false');
          }
          const forward = forwardRaw === 'true';
          const count = parsePositiveInt(
            url.searchParams.get('count') ?? undefined,
            200,
            1,
            1000,
            'count',
          );
          const data = await this.gateway.getHistoryCandlesticks({
            symbol,
            period,
            adjust,
            session,
            mode,
            start,
            end,
            forward,
            datetime,
            count,
            priority,
          });
          this.sendJson(
            res,
            200,
            { symbol, market, period, adjust, session, mode, ...data },
            method === 'HEAD',
          );
          return;
        }
        case '/v1/depth': {
          const symbol = normalizeSymbol(url.searchParams.get('symbol') ?? '');
          const data = await this.gateway.getDepth(symbol, priority);
          this.sendJson(res, 200, data, method === 'HEAD');
          return;
        }
        case '/v1/trades': {
          const symbol = normalizeSymbol(url.searchParams.get('symbol') ?? '');
          const count = parsePositiveInt(
            url.searchParams.get('count') ?? undefined,
            50,
            1,
            1000,
            'count',
          );
          const trades = await this.gateway.getTrades(symbol, count, priority);
          this.sendJson(res, 200, { symbol, market: detectMarket(symbol), trades }, method === 'HEAD');
          return;
        }
        case '/v1/intraday': {
          const symbol = normalizeSymbol(url.searchParams.get('symbol') ?? '');
          const market = detectMarket(symbol);
          const session = parseSessionMode(url.searchParams.get('session') ?? undefined, market);
          const lines = await this.gateway.getIntraday(symbol, session, priority);
          this.sendJson(res, 200, { symbol, market, session, lines }, method === 'HEAD');
          return;
        }
        case '/v1/calc-indexes': {
          const symbols = normalizeSymbols(url.searchParams.get('symbols') ?? '');
          const indexes = parseCalcIndexes(url.searchParams.get('indexes') ?? undefined);
          const items = await this.gateway.getCalcIndexes(symbols, indexes, priority);
          this.sendJson(res, 200, { items, indexes }, method === 'HEAD');
          return;
        }
        case '/v1/trading-session': {
          const sessions = await this.gateway.getTradingSession(priority);
          this.sendJson(res, 200, { sessions }, method === 'HEAD');
          return;
        }
        case '/v1/trading-days': {
          const market = parseMarketParam(url.searchParams.get('market') ?? undefined);
          const begin = parseDateParam(url.searchParams.get('begin') ?? undefined, 'begin');
          const end = parseDateParam(url.searchParams.get('end') ?? undefined, 'end');
          const data = await this.gateway.getTradingDays(market, begin, end, priority);
          this.sendJson(res, 200, data, method === 'HEAD');
          return;
        }
        default:
          this.sendJson(res, 404, { error: { code: 'NOT_FOUND', message: `Unknown route ${url.pathname}` } });
      }
    } catch (err) {
      if (err instanceof HubError) {
        this.sendJson(res, err.status, {
          error: {
            code: err.code,
            message: err.message,
            ...(err.upstreamCode !== undefined ? { upstreamCode: err.upstreamCode } : {}),
          },
        });
        return;
      }
      this.sendJson(res, 500, {
        error: {
          code: 'INTERNAL_ERROR',
          message: err instanceof Error ? err.message : String(err),
        },
      });
    }
  }

  private sendJson(res: ServerResponse, status: number, payload: unknown, headOnly = false): void {
    const body = JSON.stringify(payload);
    res.writeHead(status, {
      'Content-Type': 'application/json; charset=utf-8',
      'Content-Length': Buffer.byteLength(body),
      'Cache-Control': 'no-store',
    });
    res.end(headOnly ? undefined : body);
  }
}
