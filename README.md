# longbridge-hub

Single-binary Go gateway for Longbridge OpenAPI market data across **US (`.US`, including Pre/Intraday/Post/Overnight)**, **HK (`.HK`)**, and **CN A-shares (`.SH` / `.SZ`)**.

Built as a pure-Go (`CGO_ENABLED=0`) static binary directly over `github.com/longbridge/openapi-protocol/go`, `github.com/longbridge/openapi-protobufs/gen/go`, and `github.com/longbridge/openapi-go/oauth` (**strictly read-only — never initializes `TradeContext` or order/account APIs**). It holds a single upstream Longbridge WebSocket connection and fans out quotes, synthesized real-time candlesticks, depth, trades, and broker queues over HTTP + WebSocket to multiple internal clients (`trend-workbench`, `stock-watch`, desktop apps, scripts).

## Features

- **Zero-dependency single binary**: Cross-compiles statically (`CGO_ENABLED=0`, embedded `time/tzdata`) for Linux (`arm64` / `amd64`), macOS (`arm64` / `amd64`), and Windows (`amd64`).
- **Single upstream WS connection**: Manages up to 480 active symbol subscriptions safely below Longbridge's 500-symbol limit, with automatic reconnect and re-subscription.
- **US / HK / CN multi-market normalization**:
  - `.US` defaults to `session=all` (Pre / Intraday / Post / Overnight).
  - `.HK` strips leading zeros on numeric tickers (e.g. `00700.HK` → `700.HK`) and supports `.HK` broker queues.
  - `.SH` / `.SZ` validates 6-digit A-share tickers.
- **Real-time candlestick synthesis**: Mirrors the official Longbridge SDK candlestick aggregator (US/HK/CN session schedules, half-day closing auction windows, US/HK trade-type rules, and `realtime` / `confirmed` push modes) for `subscribe_candlesticks`.
- **Coalescing & Micro-Batching**:
  - `Singleflight` deduplicates concurrent `/v1/kline`, `/v1/kline/history`, `/v1/depth`, `/v1/trades`, `/v1/intraday`, `/v1/calc-indexes`, `/v1/trading-session`, and `/v1/trading-days` requests.
  - `SymbolBatcher` merges concurrent `/v1/quote` and `/v1/static` calls arriving within 40ms into batched upstream requests (up to 500 symbols/request).
- **Priority Rate Limiting**: Token bucket (`6 req/s`, burst `6`, max `3` concurrent) with `high` priority (interactive/WS) draining before `low` priority (`X-Priority: low` / `?priority=low` for background collectors), plus exponential backoff on upstream `301606`.
- **Quota Error Isolation**: Upstream `301607 (limit:0)` on `/v1/kline/history` activates a 6-hour history guard without affecting live `/v1/quote`, `/v1/kline`, or `/v1/stream`.
- **Degraded Startup on Missing Auth**: Starts cleanly with `/health` reporting `status: "auth_required"` before OAuth login.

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

## Build & Cross-Platform Release

```bash
make build          # Build ./bin/longbridge-hub for current host
make test           # Run go test -race -count=1 ./...
make release        # Build static binaries for linux/darwin/windows into dist/
```

CLI usage:

```bash
./bin/longbridge-hub serve [--env-file ~/.config/longbridge-hub/hub.env]
./bin/longbridge-hub auth  [--env-file ~/.config/longbridge-hub/hub.env]
./bin/longbridge-hub version
```

## Authentication Setup

### Option A: OAuth 2.0 (Recommended)

Token files are stored in `~/.longbridge/openapi/tokens/<client_id>` and client metadata in `~/.config/longbridge-hub/oauth.json` (100% compatible with Longbridge OpenAPI OAuth).

```bash
./bin/longbridge-hub auth
```

On a headless Linux server, forward the OAuth callback port (`60355`) from your laptop during one-time authorization:

```bash
ssh -L 60355:127.0.0.1:60355 user@server
# In the SSH session:
./bin/longbridge-hub auth
# After completing browser authorization:
systemctl --user restart longbridge-hub.service
```

### Option B: Legacy API Key

Set `LB_HUB_AUTH_MODE=apikey` along with `LONGBRIDGE_APP_KEY`, `LONGBRIDGE_APP_SECRET`, and `LONGBRIDGE_ACCESS_TOKEN` in `~/.config/longbridge-hub/hub.env`.

### Optional: Upstream SOCKS5 Proxy (Mainland China CN Real-Time Egress)

To route all Longbridge upstream traffic (REST API, OAuth, and Quote WebSocket) through a SOCKS5 proxy—for example, to obtain CN A-share real-time quotes (`CN_L1_ChinaMainland_EL`) from an overseas host via a Mainland China Tailscale/SOCKS5 node—set `LB_HUB_SOCKS5_PROXY` (and `LB_HUB_REGION=cn` for Mainland China `*.longbridge.cn` endpoints) in `~/.config/longbridge-hub/hub.env`:

```ini
LB_HUB_REGION=cn
LB_HUB_SOCKS5_PROXY=socks5://100.x.x.x:1080
```

Bare `host:port` values default to `socks5h://` (remote DNS resolution). Credentials (`socks5h://user:pass@host:port`) are supported and automatically redacted from startup logs.

## Deployment (Linux `systemd --user`)

### Deploying a prebuilt static binary (no Go required on target host)

```bash
./scripts/build-release.sh
scp dist/longbridge-hub-linux-arm64 user@server:/tmp/
ssh user@server 'cd ~/stock/longbridge-hub && ./deploy/linux/deploy.sh --binary /tmp/longbridge-hub-linux-arm64 --update-service && rm -f /tmp/longbridge-hub-linux-arm64'
```

### Building directly on the Linux host (if Go is installed)

```bash
./deploy/linux/deploy.sh --update-service
```
