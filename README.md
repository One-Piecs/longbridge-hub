# longbridge-hub

Independent Longbridge OpenAPI market data gateway for **US (`.US`, including Pre/Intraday/Post/Overnight)**, **HK (`.HK`)**, and **CN A-shares (`.SH` / `.SZ`)**.

Built on the official `longbridge` Node.js SDK (`QuoteContext` only — strictly read-only, never initializes `TradeContext`), `longbridge-hub` holds the single upstream Longbridge WebSocket connection and fans out quotes, candlesticks, depth, trades, and broker queues over HTTP + WebSocket to multiple internal clients (`trend-workbench`, `stock-watch`, scripts, desktop apps) with request coalescing, micro-batching, refcounted subscriptions, and priority rate limiting.

## Features

- **Single upstream WS connection**: Manages up to 480 active symbol subscriptions safely below Longbridge's 500-symbol cap.
- **US / HK / CN multi-market normalization**:
  - `.US` defaults to `session=all` (Pre / Intraday / Post / Overnight).
  - `.HK` normalizes leading zeros on numeric tickers (e.g. `00700.HK` → `700.HK`) and supports `.HK` broker queues.
  - `.SH` / `.SZ` validates 6-digit A-share tickers.
- **Coalescing & Micro-Batching**:
  - `Singleflight` deduplicates identical concurrent `/v1/kline`, `/v1/kline/history`, `/v1/depth`, `/v1/trades`, `/v1/intraday`, and `/v1/calc-indexes` calls.
  - `SymbolBatcher` merges concurrent `/v1/quote` and `/v1/static` calls arriving within 40ms into batched upstream requests (up to 500 symbols/request).
- **Priority Rate Limiting**: Token bucket (`6 req/s`, burst `6`, max `3` concurrent) with `high` priority (interactive/WS) draining before `low` priority (`X-Priority: low` / `?priority=low` for background collectors), plus automatic exponential backoff on upstream `301606`.
- **Quota Error Isolation**: Upstream `301607 (limit:0)` on `/v1/kline/history` activates a 6-hour history guard without affecting live `/v1/quote`, `/v1/kline`, or `/v1/stream`.
- **Degraded Startup on Missing Auth**: Starts cleanly with `/health` reporting `status: "auth_required"` so systemd does not crash-loop before OAuth login.

## HTTP & WebSocket API

All `/v1/*` routes require `Authorization: Bearer <LB_HUB_API_TOKEN>` when `LB_HUB_API_TOKEN` is set. `/v1/stream` accepts either `Authorization: Bearer <token>` header or `?token=<token>`.

| Endpoint | Description |
| --- | --- |
| `GET /health` | Service status (`ok` / `auth_required` / `error`), rate-limiter stats, subscription stats, cache stats |
| `GET /v1/meta` | Upstream member ID, quote level, and activated market data packages |
| `GET /v1/quote?symbols=AAPL.US,700.HK,600519.SH` | Real-time quotes (hits WS snapshot cache first, then micro-batched upstream) |
| `GET /v1/static?symbols=AAPL.US,700.HK,600519.SH` | Security static info (24h cached + micro-batched) |
| `GET /v1/kline?symbol=AAPL.US&period=1m&count=800&adjust=none&session=all` | Candlesticks (hits live WS candle buffer when subscribed, else Singleflight + TTL cache) |
| `GET /v1/kline/history?symbol=700.HK&period=1d&mode=date&start=2026-01-01&end=2026-11-25` | Historical candlesticks (`mode=date` with `start`/`end` or `mode=offset` with `datetime`/`forward`/`count`) |
| `GET /v1/depth?symbol=700.HK` | Level 2 order book depth |
| `GET /v1/trades?symbol=AAPL.US&count=50` | Recent tick-by-tick trades |
| `GET /v1/intraday?symbol=700.HK&session=intraday` | Intraday minute line |
| `GET /v1/calc-indexes?symbols=700.HK,600519.SH` | Valuation & calculated indexes |
| `GET /v1/trading-session` | Exchange trading session schedules |
| `GET /v1/trading-days?market=HK&begin=2026-11-01&end=2026-11-30` | Trading calendar days |
| `WS /v1/stream` | Bidirectional JSON WebSocket stream |

### WebSocket Protocol (`/v1/stream`)

Client messages:
- `{"action":"ping"}`
- `{"action":"subscribe","symbols":["AAPL.US","700.HK","600519.SH"],"channels":["quote"]}` (`channels`: `quote`, `depth`, `trades`, `brokers`)
- `{"action":"unsubscribe","symbols":["700.HK"],"channels":["quote"]}`
- `{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}`
- `{"action":"unsubscribe_candlesticks","symbol":"AAPL.US","period":"1m"}`

Server events: `welcome`, `ack`, `quote_snapshot`, `quote`, `candlesticks_snapshot`, `candlestick`, `depth`, `trades`, `brokers`, `pong`, `error`.

## Authentication Setup

### Option A: OAuth 2.0 (Recommended)

```bash
npm run build
npm run auth
```

On a headless Linux server, forward the OAuth callback port (`60355`) from your laptop during the one-time authorization:

```bash
ssh -L 60355:127.0.0.1:60355 user@server
# In the SSH session:
cd ~/stock/longbridge-hub && npm run auth
# After completing browser authorization:
systemctl --user restart longbridge-hub.service
```

### Option B: Legacy API Key

Set `LB_HUB_AUTH_MODE=apikey` along with `LONGBRIDGE_APP_KEY`, `LONGBRIDGE_APP_SECRET`, and `LONGBRIDGE_ACCESS_TOKEN` in `~/.config/longbridge-hub/hub.env`.

## Deployment (Linux `systemd --user`)

```bash
./deploy/linux/deploy.sh
```

The deploy script reuses Node.js 24 at `~/.local/opt/node24`, builds and tests the service, initializes `~/.config/longbridge-hub/hub.env` (binding `127.0.0.1` + Tailscale IPv4 with a generated `LB_HUB_API_TOKEN` on first run), installs `~/.config/systemd/user/longbridge-hub.service`, and verifies `http://127.0.0.1:44130/health`.
