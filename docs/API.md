# longbridge-hub 对外接口文档

面向 Hub 下游客户端（`trend-workbench`、`stock-watch`、桌面端、脚本、MDS 采集器）的完整接口参考。

本文由 `hub/server.go`、`hub/types.go`、`hub/subscription_hub.go`、`hub/history_contract.go`、`hub/reliable.go`、`hub/symbols.go` 的实际实现整理，是接口事实来源的直接映射。协议演进与契约约束见 [`remediation/PROTOCOL.md`](remediation/PROTOCOL.md)。

---

## 1. 通用约定

### 1.1 基址

| 项 | 值 |
| --- | --- |
| 监听地址 | `LB_HUB_HOSTS`（逗号分隔，默认 `127.0.0.1`） |
| 端口 | `LB_HUB_PORT`，默认 `44130` |
| 协议 | HTTP/1.1 + WebSocket |
| 代码标识 | `{code}.US` / `{n}.HK` / `{code}.SH` / `{code}.SZ` |

### 1.2 鉴权

- 配置了 `LB_HUB_API_TOKEN` 后，**除 `/health` 外的所有 `/v1/*` 接口**必须携带：
  ```
  Authorization: Bearer <LB_HUB_API_TOKEN>
  ```
- `/v1/stream` 额外允许查询参数 `?token=<token>`。
- 令牌比较使用 SHA-256 摘要 + 常量时间比较。
- 未配置 `LB_HUB_API_TOKEN` 时全部接口不需要鉴权。
- 鉴权失败返回 `401`：
  ```json
  {"error":{"code":"UNAUTHORIZED","message":"Valid Bearer token required"}}
  ```
  WebSocket 升级失败返回纯文本 `Unauthorized` + 401。

### 1.3 请求方法

- 只允许 `GET` 与 `HEAD`，其他方法返回 `405 METHOD_NOT_ALLOWED`。
- `HEAD` 返回与 `GET` 完全相同的响应头（含 `Content-Length`），不带响应体。
- 响应固定头：
  ```
  Content-Type: application/json; charset=utf-8
  Content-Length: <n>
  Cache-Control: no-store
  ```

### 1.4 优先级

后台采集类请求可降级，避免挤占交互请求的上游令牌：

- 请求头 `X-Priority: low`，或
- 查询参数 `priority=low`

未指定或任何其他值一律按 `high` 处理。

### 1.5 错误响应

所有错误统一信封：

```json
{
  "error": {
    "code": "INVALID_SYMBOL",
    "message": "Invalid symbol \"AAPL\". Expected suffix .US, .HK, .SH, or .SZ",
    "upstreamCode": 301607
  }
}
```

`upstreamCode` 仅在错误可归因到长桥上游错误码时出现（可选字段）。

### 1.6 标点 / 参数规范化

- 代码大小写不敏感，内部统一大写。
- `.HK` 数字代码自动去前导零：`00700.HK` → `700.HK`。
- `symbols` 参数为逗号分隔列表，单次最多 500 个，自动去重，空项跳过。
- 会话默认值：`.US` → `all`；`.HK` / `.SH` / `.SZ` → `intraday`（即使显式传 `all` 也会被收敛为 `intraday`）。

---

## 2. HTTP 接口一览

| 方法 | 路径 | 需要鉴权 | 说明 |
| --- | --- | --- | --- |
| GET/HEAD | `/health` | 否 | 健康状态、上游状态、限流/订阅/缓存统计 |
| GET/HEAD | `/v1/meta` | 是 | 上游账号等级、行情包、传输世代与恢复状态 |
| GET/HEAD | `/v1/quote` | 是 | 实时报价（批量） |
| GET/HEAD | `/v1/static` | 是 | 标的基础静态信息（批量） |
| GET/HEAD | `/v1/kline` | 是 | 近期 K 线 |
| GET/HEAD | `/v1/kline/history` | 是 | 历史 K 线（date / offset 两种游标） |
| GET/HEAD | `/v1/depth` | 是 | 买卖盘口深度 |
| GET/HEAD | `/v1/trades` | 是 | 最近逐笔成交 |
| GET/HEAD | `/v1/intraday` | 是 | 分时走势 |
| GET/HEAD | `/v1/calc-indexes` | 是 | 估值 / 衍生指标（批量） |
| GET/HEAD | `/v1/trading-session` | 是 | 各市场交易时段表 |
| GET/HEAD | `/v1/trading-days` | 是 | 市场交易日历 |
| GET/HEAD | `/v1/news` | 是 | 个股新闻 |
| WS | `/v1/stream` | 是 | 实时推流（默认 legacy，可 `?protocol=reliable-v1`） |

未匹配路径返回 `404 NOT_FOUND`。

---

## 3. HTTP 接口详情

### 3.1 `GET /health`

无需鉴权。用于存活探测与运行态诊断。

```bash
curl -s localhost:44130/health | jq
```

响应（`GatewayHealth`）：

```json
{
  "status": "ok",
  "authRequired": false,
  "uptimeSec": 3412,
  "upstream": { "ready": true, "status": "ready", "authMode": "oauth", "quoteLevel": "lv2", "packages": [] },
  "rateLimiter": { "inFlight": 0, "queuedHigh": 0, "queuedLow": 0, "totalExecuted": 981 },
  "subscriptions": { "connectedClients": 2, "uniqueSymbols": 5, "maxSubscriptions": 480 },
  "caches": {
    "quote": { "size": 5, "hits": 900, "misses": 30 },
    "staticInfo": { "size": 5, "hits": 12, "misses": 2 },
    "kline": { "size": 8, "hits": 120, "misses": 9 }
  },
  "historyUnsupportedUntil": null,
  "historyGuard": { "active": false, "untilMs": null, "persisted": false, "source": "upstream", "restartSemantics": "UNKNOWN" },
  "historyContract": { "declared": "unverified", "timezone": "UNKNOWN", "boundary": "UNKNOWN", "version": "r0-unverified", "strictReady": false }
}
```

`status` 取值：

| 值 | 含义 |
| --- | --- |
| `ok` | 上游就绪 |
| `auth_required` | 尚未完成 OAuth / API Key 未配置，服务降级启动 |
| `error` | 上游异常 |

关键字段说明：

| 字段 | 说明 |
| --- | --- |
| `upstream.epoch` | 上游传输世代，重连后递增；旧世代派生状态全部作废 |
| `upstream.recoveryState` | `DEGRADED` / `RECONNECTING` / `RESUBSCRIBING` / `RECOVERING` / `READY` |
| `historyUnsupportedUntil` | Unix **毫秒**；非 null 表示历史护栏生效中（触发过 `301607 limit:0`） |
| `historyGuard.persisted` | 恒为 `false`：护栏是进程内的，重启后 Hub 不声称配额已恢复 |
| `historyGuard.restartSemantics` | 恒为 `UNKNOWN`，直到与供应商就重启语义达成契约 |
| `historyContract.strictReady` | 为 true 时才允许 `/v1/kline/history?contract=strict-v1` |
| `overnightMode` | 夜盘（23/5）是合成还是仅计数；客户端不得从 tick 存在与否推断覆盖率 |
| `usSessionSchedule` | 当日生效的美股时段表：`legacy-16h` 或 `235` |
| `us235Cutover` | 23/5 时段表的切换日期 |
| `dirtyCandleSeriesCount` / `candleInvalidations` | 已停止合成的序列数及原因分布 |
| `calendars` | 各市场日历缓存覆盖区间、抓取时间、是否过期 |

可选诊断计数（为 0 时省略）：`pushDroppedCount`、`ingressDrops`、`staleEpochDroppedCount`、`calendarSkippedCount`、`calendarSkipBreakdown`、`downstreamDroppedCount`、`downstreamDrops`、`downstreamOverflowCount`。

---

### 3.2 `GET /v1/meta`

上游账号与传输状态。可靠流客户端在订阅前通常先读它。

```bash
curl -s -H "Authorization: Bearer $TOKEN" localhost:44130/v1/meta | jq
```

响应（`UpstreamMeta`）：

```json
{
  "ready": true,
  "status": "ready",
  "authMode": "oauth",
  "memberId": 1234567,
  "quoteLevel": "lv2",
  "packages": [
    { "key": "US_LV2", "name": "US LV2", "description": "", "startAt": "2026-01-01T00:00:00Z", "endAt": "2027-01-01T00:00:00Z" }
  ],
  "epoch": 7,
  "recoveryState": "READY",
  "recoveryAttempts": 0,
  "recoveryFailures": 0,
  "recoveryBarrierVerified": true,
  "wireRequestCount": 981,
  "resubscribeReverted": 0
}
```

| 字段 | 说明 |
| --- | --- |
| `ready` | 上游可服务 |
| `status` | `ready` / `auth_required` / `degraded` / … |
| `reason` | 未就绪时的原因（省略） |
| `memberId` | 长桥会员 ID（未就绪时省略） |
| `quoteLevel` | 行情等级 |
| `packages` | 已激活行情包，未激活时为空数组 |
| `epoch` | 传输世代 |
| `recoveryState` | 恢复状态 |

---

### 3.3 `GET /v1/quote`

实时报价。命中 WS 快照缓存时直出；否则经 40ms 微批合并回源（单批 ≤ 500 标的）。TTL 默认 2500ms（`LB_HUB_QUOTE_TTL_MS`）。

| 参数 | 必填 | 说明 |
| --- | --- | --- |
| `symbols` | 是 | 逗号分隔，1–500 个 |

```bash
curl -s -H "Authorization: Bearer $TOKEN" \
  'localhost:44130/v1/quote?symbols=AAPL.US,700.HK,600519.SH&priority=low' | jq
```

响应（`QuotesResponse`）：

```json
{
  "quotes": [
    {
      "symbol": "AAPL.US",
      "market": "US",
      "lastDone": 231.45,
      "prevClose": 229.87,
      "open": 230.1,
      "high": 232.0,
      "low": 229.5,
      "timestamp": "2026-12-05T21:03:11Z",
      "time": 1796511791,
      "volume": 12345678,
      "turnover": 2.85e9,
      "tradeStatus": "Normal",
      "preMarketQuote": null,
      "postMarketQuote": null,
      "overnightQuote": null
    }
  ],
  "cacheHitCount": 1,
  "streamHitCount": 2,
  "coalesced": false
}
```

`NormalizedQuote` 字段类型：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `symbol` | string | 规范化代码 |
| `market` | `US` \| `HK` \| `CN` | 市场 |
| `lastDone` `prevClose` `open` `high` `low` `turnover` | number \| null | 价格类，缺数据为 null |
| `timestamp` | string | ISO-8601 UTC |
| `time` | number | Unix 秒 |
| `volume` | number | 整数 |
| `tradeStatus` | string | 上游交易状态 |
| `preMarketQuote` `postMarketQuote` `overnightQuote` | object \| null | 盘前/盘后/夜盘报价，结构见下 |

`NormalizedPrePostQuote`：

```json
{ "lastDone": 231.1, "timestamp": "2026-12-05T13:02:00Z", "time": 1796485320,
  "volume": 1200, "turnover": 277320.0, "high": 231.5, "low": 230.9, "prevClose": 229.87 }
```

---

### 3.4 `GET /v1/static`

标的基础静态信息。TTL 默认 24 小时（`LB_HUB_STATIC_TTL_MS`），同样走微批。

| 参数 | 必填 | 说明 |
| --- | --- | --- |
| `symbols` | 是 | 逗号分隔，1–500 个 |

响应（`StaticInfoResponse`）：

```json
{
  "items": [
    {
      "symbol": "700.HK",
      "market": "HK",
      "nameCn": "腾讯控股",
      "nameEn": "TENCENT",
      "nameHk": "騰訊控股",
      "exchange": "HKEX",
      "currency": "HKD",
      "lotSize": 100,
      "totalShares": 9200000000,
      "circulatingShares": 9200000000,
      "hkShares": 0,
      "eps": 22.1,
      "epsTtm": 22.1,
      "bps": 118.4,
      "dividendYield": 0.007,
      "board": "MainBoard"
    }
  ],
  "cacheHitCount": 0,
  "coalesced": false
}
```

`eps`、`epsTtm`、`bps`、`dividendYield` 可为 null。

---

### 3.5 `GET /v1/kline`

近期 K 线。已订阅该序列时直接读内存环形缓冲（`source=stream`），否则 Singleflight + 短 TTL 缓存 + 上游。

| 参数 | 必填 | 默认 | 说明 |
| --- | --- | --- | --- |
| `symbol` | 是 | — | 单个标的 |
| `period` | 否 | `1m` | 见周期表 |
| `count` | 否 | `200` | 1–1000 |
| `adjust` | 否 | `none` | `none` / `forward` |
| `session` | 否 | 按市场 | `intraday` / `all` |

周期：`1m 2m 3m 5m 10m 15m 20m 30m 45m 1h 2h 3h 4h 1d 1w 1M 1Q 1y`（大小写不敏感，`1M` 为月、`1m` 为分）。

```bash
curl -s -H "Authorization: Bearer $TOKEN" \
  'localhost:44130/v1/kline?symbol=AAPL.US&period=5m&count=100&session=all' | jq
```

响应：

```json
{
  "symbol": "AAPL.US",
  "market": "US",
  "period": "5m",
  "adjust": "none",
  "session": "all",
  "candles": [ /* NormalizedCandlestick[] */ ],
  "source": "stream",
  "coalesced": false
}
```

`source` 取值：`stream`（内存环形缓冲）/ `cache` / `upstream` / `process`。

`NormalizedCandlestick`：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `time` | number | bar 开盘 Unix 秒 |
| `timestamp` | string | ISO-8601 UTC，与 `time` 必须一致 |
| `open` `high` `low` `close` | number | |
| `volume` | number | 非负整数 |
| `turnover` | number \| null | |
| `session` | `Intraday` \| `Pre` \| `Post` \| `Overnight` \| `Unknown` | **实际**时段，非请求时段 |
| `revision` | number | 同一 bar 身份的迟到修订序号，从 0 起；为 0 时省略 |
| `observedAt` | string | Hub 实际观察到该事件的时间（ISO UTC），为空时省略 |
| `quality` | `PROVISIONAL` \| `CONFIRMED` | 行级最终性；`CONFIRMED` 不等于对历史校验过 |

参数错误码：`INVALID_SYMBOL`、`INVALID_PERIOD`、`INVALID_ADJUST`、`INVALID_SESSION`。

---

### 3.6 `GET /v1/kline/history`

历史 K 线。两种游标模式，互斥。

| 参数 | 必填 | 默认 | 说明 |
| --- | --- | --- | --- |
| `symbol` | 是 | — | |
| `period` | 否 | `1d` | 同上 |
| `adjust` | 否 | `none` | |
| `session` | 否 | 按市场 | |
| `mode` | 否 | `auto` | `date` / `offset` / `auto` |
| `start` `end` | date 模式必填 | — | `YYYY-MM-DD` |
| `datetime` | offset 模式必填（strict） | — | 游标文本 |
| `forward` | 否 | `false` | `true` / `false` |
| `count` | 否 | `200` | 1–1000 |
| `contract` | 否 | 不传 | 仅接受 `strict-v1` |

`mode=auto`（不传）行为：给了 `start`/`end` 走 date，否则走 offset。

```bash
# date 模式
curl -s -H "Authorization: Bearer $TOKEN" \
  'localhost:44130/v1/kline/history?symbol=700.HK&period=1d&mode=date&start=2026-01-01&end=2026-11-25'

# offset 模式（strict）
curl -s -H "Authorization: Bearer $TOKEN" \
  'localhost:44130/v1/kline/history?symbol=AAPL.US&period=1m&mode=offset&datetime=2026-12-05T09:30:00Z&count=1000&forward=true&contract=strict-v1'
```

响应：

```json
{
  "symbol": "700.HK",
  "market": "HK",
  "period": "1d",
  "adjust": "none",
  "session": "intraday",
  "mode": "date",
  "candles": [ /* NormalizedCandlestick[] */ ],
  "coalesced": false,
  "cursor": {
    "timezone": "UNKNOWN",
    "boundary": "UNKNOWN",
    "version": "r0-unverified",
    "input": "2026-12-05T09:30:00Z",
    "secondsDropped": false
  },
  "metadata": {
    "requestedCount": 200,
    "returnedCount": 137,
    "truncated": false,
    "atCap": false,
    "firstTime": 1764547200,
    "lastTime": 1796342400,
    "cursor": { "timezone": "UNKNOWN", "boundary": "UNKNOWN", "version": "r0-unverified" },
    "constraints": { "maxCount": 1000, "modes": ["offset", "date"], "cursorTimezone": "UNKNOWN" },
    "verified": false
  },
  "contract": "strict-v1"
}
```

`contract` 仅在显式请求 `contract=strict-v1` 时回显。

**游标契约（`cursor` / `metadata.cursor`）**

| 字段 | 取值 | 说明 |
| --- | --- | --- |
| `timezone` | `UNKNOWN` \| `market-local` | 游标文本解释时区；`market-local` 且 DST 感知仅在运营商显式声明后出现 |
| `boundary` | `UNKNOWN` \| `inclusive` | 锚点分钟是否包含在返回页内 |
| `version` | `r0-unverified` \| `probed-2026-12-05` | |
| `input` | string | 调用方传入的游标原文回显 |
| `secondsDropped` | bool | 传入秒级精度且供应商无法寻址时为 true |
| `evidence` | string | 声明所依据的探测记录 |

声明开关：`LB_HUB_HISTORY_CURSOR_CONTRACT`，取 `unverified`（默认）或 `probed-2026-12-05`。默认状态下 `strict-v1` 返回 `503 HISTORY_CONTRACT_UNAVAILABLE`。

**`metadata` 语义**

- `atCap=true` 表示该页用满预算，即使 `truncated=false` 也可能仍有更多数据。
- `truncated=false` **绝不**等价于"完整"；采集器必须按真实边界推进、去重、校验集合差。
- `verified=false` 表示 `constraints` 中的时区语义尚未经授权探测确认。

**strict-v1 额外规则**：必须显式 `mode`；date 模式要求 `start<=end`；offset 模式必须带 `datetime`；不得混用两套参数。

历史护栏：上游返回 `301607 (limit:0)` 时开启 6 小时护栏，期间本接口返回 `HISTORY_QUOTA_EXCEEDED`，但 `/v1/quote`、`/v1/kline`、`/v1/stream` 不受影响。

---

### 3.7 `GET /v1/depth`

买卖盘口。

| 参数 | 必填 |
| --- | --- |
| `symbol` | 是 |

响应（`NormalizedDepth`）：

```json
{
  "symbol": "700.HK",
  "market": "HK",
  "asks": [ { "position": 1, "price": 401.2, "volume": 3200, "orderNum": 12 } ],
  "bids": [ { "position": 1, "price": 401.0, "volume": 4100, "orderNum": 9 } ],
  "timestamp": "2026-12-05T06:03:11Z"
}
```

档位数取决于行情权限（A 股 LV1 为 5 档，港股 LV2 为 10 档）。`price` 可为 null（空档）。

---

### 3.8 `GET /v1/trades`

最近逐笔成交。

| 参数 | 必填 | 默认 | 说明 |
| --- | --- | --- | --- |
| `symbol` | 是 | — | |
| `count` | 否 | `50` | 1–1000 |

```json
{
  "symbol": "AAPL.US",
  "market": "US",
  "trades": [
    { "price": 231.45, "volume": 100, "timestamp": "2026-12-05T21:03:11Z",
      "time": 1796511791, "tradeType": "Normal", "direction": "Up", "tradeSession": "Intraday" }
  ]
}
```

---

### 3.9 `GET /v1/intraday`

分时走势。

| 参数 | 必填 | 默认 | 说明 |
| --- | --- | --- | --- |
| `symbol` | 是 | — | |
| `session` | 否 | 按市场 | `intraday` / `all` |

```json
{
  "symbol": "700.HK",
  "market": "HK",
  "session": "intraday",
  "lines": [
    { "time": 1796485800, "timestamp": "2026-12-05T01:30:00Z",
      "price": 400.8, "volume": 12000, "turnover": 4809600.0, "avgPrice": 400.8 }
  ]
}
```

`turnover`、`avgPrice` 可为 null。

---

### 3.10 `GET /v1/calc-indexes`

估值与衍生指标，批量。

| 参数 | 必填 | 说明 |
| --- | --- | --- |
| `symbols` | 是 | 1–500 个 |
| `indexes` | 否 | 逗号分隔指标键；省略时用默认集 |

可选指标键（共 18 个）：

```text
last_done change_value change_rate volume turnover ytd_change_rate turnover_rate
total_market_value capital_flow amplitude volume_ratio pe_ttm_ratio pb_ratio
dividend_ratio_ttm five_day_change_rate ten_day_change_rate half_year_change_rate
five_minutes_change_rate
```

默认集：`last_done change_value change_rate volume turnover turnover_rate total_market_value pe_ttm_ratio pb_ratio dividend_ratio_ttm`。

```json
{
  "items": [
    {
      "symbol": "700.HK",
      "market": "HK",
      "lastDone": 401.0,
      "changeValue": 1.2,
      "changeRate": 0.003,
      "volume": 12000000,
      "turnover": 4.8e9,
      "turnoverRate": 0.0013,
      "totalMarketValue": 3.7e12,
      "peTtmRatio": 18.2,
      "pbRatio": 3.4,
      "dividendRatioTtm": 0.007,
      "ytdChangeRate": null,
      "capitalFlow": null,
      "amplitude": null,
      "volumeRatio": null,
      "fiveDayChangeRate": null,
      "tenDayChangeRate": null,
      "halfYearChangeRate": null,
      "fiveMinutesChangeRate": null
    }
  ],
  "indexes": ["last_done", "change_value", "..."]
}
```

响应中所有指标字段恒存在，未请求或不可得时为 `null`。未知指标键返回 `400 INVALID_INDEX`。

---

### 3.11 `GET /v1/trading-session`

各市场交易时段表，无参数。

```json
{
  "sessions": [
    {
      "market": "US",
      "sessions": [
        { "beginTime": "04:00", "endTime": "09:30", "tradeSession": "Pre" },
        { "beginTime": "09:30", "endTime": "16:00", "tradeSession": "Intraday" },
        { "beginTime": "16:00", "endTime": "20:00", "tradeSession": "Post" },
        { "beginTime": "20:00", "endTime": "04:00", "tradeSession": "Overnight" }
      ]
    }
  ]
}
```

美股时段表在 23/5 切换日之后变更，当前生效表见 `/health` 的 `usSessionSchedule`。

---

### 3.12 `GET /v1/trading-days`

交易日历。

| 参数 | 必填 | 说明 |
| --- | --- | --- |
| `market` | 是 | `US` / `HK` / `CN` |
| `begin` | 是 | `YYYY-MM-DD` |
| `end` | 是 | `YYYY-MM-DD` |

```json
{
  "market": "HK",
  "tradingDays": ["2026-11-02", "2026-11-03"],
  "halfTradingDays": ["2026-12-24"]
}
```

日期格式非法返回 `INVALID_DATE`；缺参返回 `MISSING_DATE` / `MISSING_MARKET`。

---

### 3.13 `GET /v1/news`

个股新闻。缓存 TTL 默认 3 分钟。

| 参数 | 必填 | 默认 | 说明 |
| --- | --- | --- | --- |
| `symbol` | 是 | — | |
| `lang` | 否 | `LONGBRIDGE_LANGUAGE`（默认 `zh-CN`） | `zh-CN` / `zh-HK` / `en` |
| `refresh` | 否 | — | `1` 或 `true` 跳过缓存 |

```json
{
  "symbol": "AAPL.US",
  "market": "US",
  "language": "zh-CN",
  "cached": true,
  "items": [
    { "id": "12345", "title": "…", "description": "…", "url": "https://…",
      "publishedAt": 1796511791, "commentsCount": 3, "likesCount": 12, "sharesCount": 1 }
  ]
}
```

`description`、`commentsCount`、`likesCount`、`sharesCount` 为可选字段（0 时省略）。上游不支持新闻能力时返回 `NEWS_UNSUPPORTED`。

---

## 4. WebSocket：`/v1/stream`

### 4.1 连接

```text
ws://<host>:<port>/v1/stream
ws://<host>:<port>/v1/stream?token=<LB_HUB_API_TOKEN>
ws://<host>:<port>/v1/stream?protocol=reliable-v1
```

- `Origin` 不做校验。
- `protocol` 省略 = legacy（既有帧形状逐字节不变）；显式传 `reliable-v1` 启用可靠协议；其他值返回 `400`。
- 读上限 256 KiB/帧；ping 周期 25s，pong 超时 60s，写超时 10s。
- 每连接命令队列上限 64 条 / 1 MiB 字节预算，超限以 `1013` 关闭。

### 4.2 客户端上行

| action | 载荷 | 说明 |
| --- | --- | --- |
| `ping` | — | 快速通道，回 `pong`，不进命令队列 |
| `subscribe` | `symbols`（数组或逗号串）、`channels` | `channels` ∈ `quote` `depth` `trades` `brokers` |
| `unsubscribe` | 同上 | |
| `subscribe_candlesticks` | `symbol`、`period`、`session` | |
| `unsubscribe_candlesticks` | `symbol`、`period` | |

```json
{"action":"ping"}
{"action":"subscribe","symbols":["AAPL.US","700.HK"],"channels":["quote","depth"]}
{"action":"unsubscribe","symbols":["700.HK"],"channels":["quote"]}
{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}
{"action":"unsubscribe_candlesticks","symbol":"AAPL.US","period":"1m"}
```

单连接订阅上限由 `LB_HUB_MAX_SUBSCRIPTIONS` 决定（默认 480，硬上限 500），在 `welcome.maxSubscriptions` 中下发。

### 4.3 服务端下行帧（legacy）

| type | 触发 | 载荷 |
| --- | --- | --- |
| `welcome` | 连接建立后首帧 | `clientId`、`maxSubscriptions`、`timestamp` |
| `pong` | `ping` | `timestamp` |
| `ack` | 每个订阅/退订命令 | 见下 |
| `quote_snapshot` | `subscribe` 命中已缓存快照 | `symbol`、`data` |
| `quote` | 实时推送 | `NormalizedPushQuote` 平铺 |
| `candlesticks_snapshot` | `subscribe_candlesticks` | `symbol`、`period`、`session`、`candlesticks` |
| `candlestick` | 实时合成 bar | `symbol`、`period`、`isConfirmed`、`candlestick`，可带 `gap` |
| `depth` | 推送 | `symbol`、`data` |
| `trades` | 推送 | `symbol`、`trades`（数组） |
| `brokers` | 推送（仅港股） | `symbol`、`data` |
| `error` | 任何失败 | `code`、`message` |

帧示例：

```json
{"type":"welcome","clientId":"c-1","maxSubscriptions":480,"timestamp":"2026-12-05T21:03:11.000Z"}
{"type":"pong","timestamp":"2026-12-05T21:03:12.000Z"}

{"type":"ack","action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}
{"type":"ack","action":"unsubscribe","symbols":["700.HK"],"channels":["quote"]}
{"type":"ack","action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m",
 "session":"all","requestedSession":"all","effectiveSession":"all"}
{"type":"ack","action":"unsubscribe_candlesticks","symbol":"AAPL.US","period":"1m"}

{"type":"quote_snapshot","symbol":"AAPL.US","data":{ /* NormalizedQuote */ }}
{"type":"quote","symbol":"AAPL.US","market":"US","lastDone":231.45,"open":230.1,
 "high":232.0,"low":229.5,"timestamp":"2026-12-05T21:03:11Z","time":1796511791,
 "volume":12345678,"turnover":2.85e9,"tradeStatus":"Normal",
 "tradeSession":"Intraday","currentVolume":100,"currentTurnover":23145.0}

{"type":"candlesticks_snapshot","symbol":"AAPL.US","period":"1m","session":"all",
 "candlesticks":[ /* NormalizedCandlestick[] */ ]}
{"type":"candlestick","symbol":"AAPL.US","period":"1m","isConfirmed":false,
 "candlestick":{ /* NormalizedCandlestick */ }}

{"type":"depth","symbol":"700.HK","data":{ /* NormalizedDepth */ }}
{"type":"trades","symbol":"AAPL.US","trades":[ /* NormalizedTrade[] */ ]}
{"type":"brokers","symbol":"700.HK","data":{ /* NormalizedBrokers */ }}
{"type":"error","code":"INVALID_JSON","message":"Message must be a JSON object"}
```

`ack` 的 `session` / `effectiveSession` 是**实际生效**时段（HK/CN 会收敛为 `intraday`），`requestedSession` 为调用方原始请求。真实时段以每根 bar 自带的 `session` 字段为准。

`NormalizedBrokers`（港股经纪席位队列）：

```json
{ "symbol":"700.HK","market":"HK",
  "askBrokers":[{"position":1,"brokerIds":[123,456]}],
  "bidBrokers":[{"position":1,"brokerIds":[789]}],
  "timestamp":"2026-12-05T06:03:11Z" }
```

### 4.4 WebSocket 错误码

| code | 说明 |
| --- | --- |
| `INVALID_JSON` | 上行不是 JSON 对象 |
| `INVALID_SYMBOL` / `INVALID_PERIOD` / `INVALID_SESSION` / `INVALID_CHANNELS` | 参数非法 |
| `MISSING_SYMBOLS` | 缺 `symbols` |
| `HUB_QUEUE_FULL` | 上游或内部队列已满 |
| `HUB_SHUTTING_DOWN` | 服务正在关闭 |
| `UPSTREAM_UNAVAILABLE` / `UPSTREAM_RATE_LIMITED` / `UPSTREAM_QUOTA_EXCEEDED` | 上游不可用/限流/额度 |
| `AUTH_REQUIRED` | 上游未授权 |
| `QUOTE_PERMISSION_DENIED` | 标的不在当前行情权限内 |
| `SYMBOL_NOT_FOUND` | 标的不存在 |
| `CALENDAR_COVERAGE_UNKNOWN` | 交易日历覆盖不足，拒绝合成 |
| `CANDLE_BOOTSTRAP_UNCERTAIN` | 快照需历史对账，不宣称最终性 |
| `CANDLE_AMBIGUOUS` | 序列出现无法本地消解的歧义，需重新对账 |
| `CANDLE_PUBLICATION_OVERFLOW` | 发布积压溢出，连接被 `1013` 关闭 |

### 4.5 `protocol=reliable-v1` 差异

启用后：

1. **首帧变为 `capabilities`**（不是 `welcome`），占 `sequence="1"`。
2. 所有业务帧与控制帧（含 `capabilities`/`ack`/snapshot/`error`/`gap`/`upstream_reconnected`/`subscription_recovered`）在 **connection scope** 上连续编号；WebSocket ping/pong 不占序号。
3. 每帧公共字段：`type`、`connectionId`、`streamEpoch`、`sequence`（uint64 十进制字符串，无前导零）。
4. `candlesticks_snapshot` 的每行改为包装对象：`candlestick`、`isConfirmed`、`revision`、`observedAt`（未知为 `null`）、`quality`、`finalKnown`；并带 `watermark`（等于该帧自身 `sequence`，服务端写占位符、序列化时替换）。
5. 上游 epoch 变化时，可靠连接先收 `upstream_reconnected`（`recoveryState` + 新 `epoch`），再收可靠形状的 `gap`（`reason=transport_epoch_changed`、`affectedSymbols=[]`、`rangeKnown=false`、`start/end=null`），再经排空后以 `1011` 关闭，新连接序号从 1 重来。重连本身是一帧，客户端不必从 `gap` 反推世代变更。
6. 恢复完成时广播 `subscription_recovered`（`recoveryState=READY` + 当前 live 蜡烛序列键）。
7. 失效通知按协议分流：可靠客户端收 `gap`（`reason`、`affectedSymbols`、`rangeKnown`、`start`/`end` 为 UTC 半开区间 RFC3339 或 `null`），legacy 客户端继续收 `CANDLE_AMBIGUOUS` 错误帧。
8. 未知 `protocol` 返回 400；Reliable 默认关闭，须显式协商。

`capabilities` 帧字段：`protocol`、`hubCommit`、`connectionId`、`sequenceScope="connection"`、`streamEpoch`、`sequence`、`features`、`recoveryState`、`upstreamEpoch`。

`features`：`epoch`、`scoped_sequence`、`revision`、`observed_at`、`gap`、`session_filter`、`snapshot_watermark`、`recovery_state`。

客户端义务（不可自动降级）：收到缺失/未知必需能力、身份变化、序列跳跃、同 seq 不同 payload、未知关键帧时，必须停止使用实时数据并触发修复。完全相同的 `scope+seq+payload` 可幂等去重。

完整契约见 [`remediation/PROTOCOL.md`](remediation/PROTOCOL.md)。

---

## 5. 错误码总表（HTTP）

| code | HTTP | 场景 |
| --- | --- | --- |
| `UNAUTHORIZED` | 401 | 缺/错 Bearer token |
| `METHOD_NOT_ALLOWED` | 405 | 非 GET/HEAD |
| `NOT_FOUND` | 404 | 未知路由 |
| `INTERNAL_ERROR` | 500 | 未分类内部错误 |
| `INTERNAL_PANIC` | 500 | 处理器 panic |
| `INVALID_SYMBOL` | 400 | 代码格式/市场不支持 |
| `MISSING_SYMBOLS` | 400 | 缺 `symbols` |
| `INVALID_PERIOD` | 400 | 周期不支持 |
| `INVALID_ADJUST` | 400 | `adjust` 不支持 |
| `INVALID_SESSION` | 400 | `session` 不支持 |
| `INVALID_CHANNELS` | 400 | 通道不支持 |
| `INVALID_MARKET` | 400 | `market` 不支持 |
| `MISSING_MARKET` | 400 | 缺 `market` |
| `INVALID_DATE` | 400 | 日期格式非法 |
| `MISSING_DATE` | 400 | 缺日期 |
| `INVALID_DATETIME` | 400 | `datetime` 非法 |
| `INVALID_BOOLEAN` | 400 | `forward` 非布尔 |
| `INVALID_INDEX` | 400 | 未支持的 calc index |
| `INVALID_PARAMETER` | 400 | 其他参数非法（如 `lang`） |
| `INVALID_NUMBER` | 400 | 整型参数非整数或越界（如 `count`） |
| `INVALID_HISTORY_MODE` | 400 | `mode` 非 offset/date/auto |
| `INVALID_HISTORY_PARAMS` | 400 | 模式与参数不匹配 |
| `UNSUPPORTED_HISTORY_CONTRACT` | 400 | `contract` 非 `strict-v1` |
| `HISTORY_CONTRACT_UNAVAILABLE` | 503 | 游标契约未验证，禁止 strict |
| `HISTORY_QUOTA_EXCEEDED` | 4xx/503 | 历史护栏生效中 / `301607` |
| `UPSTREAM_RATE_LIMITED` | 429 | 上游 `301606` 限流 |
| `UPSTREAM_QUOTA_EXCEEDED` | 429 | 上游额度耗尽 |
| `UPSTREAM_UNAVAILABLE` | 503 | 上游连接不可用/重连中 |
| `UPSTREAM_INVALID_REQUEST` | 400 | 上游拒绝请求参数 |
| `UPSTREAM_EMPTY_RESPONSE` | 502 | 期望响应但收到空包 |
| `UPSTREAM_DECODE_ERROR` | 502 | 上游响应无法解码 |
| `UPSTREAM_ERROR` | 502 | 其他上游错误 |
| `QUOTE_PERMISSION_DENIED` | 403 | 行情权限不足 |
| `SYMBOL_NOT_FOUND` | 404 | 标的不存在 |
| `AUTH_REQUIRED` | 503 | 上游未授权 |
| `NEWS_UNSUPPORTED` | 501 | 上游不支持新闻 |
| `CALENDAR_COVERAGE_UNKNOWN` | 503 | 日历覆盖不足 |
| `HUB_QUEUE_FULL` | 503 | 内部队列满 |
| `HUB_SHUTTING_DOWN` | 503 | 服务关闭中 |

---

## 6. 相关配置项

| 环境变量 | 默认 | 说明 |
| --- | --- | --- |
| `LB_HUB_HOSTS` | `127.0.0.1` | 监听地址，逗号分隔多地址 |
| `LB_HUB_PORT` | `44130` | 监听端口（1024–65535） |
| `LB_HUB_API_TOKEN` | 空 | 下游 Bearer 令牌；空则关闭鉴权 |
| `LB_HUB_MAX_SUBSCRIPTIONS` | `480` | 上游活跃订阅上限（≤500） |
| `LB_HUB_RATE_PER_SEC` | `6` | 上游请求令牌速率 |
| `LB_HUB_RATE_BURST` | `6` | 突发容量 |
| `LB_HUB_MAX_CONCURRENT` | `3` | 上游并发上限 |
| `LB_HUB_MAX_QUEUE` | `200` | 等待队列深度 |
| `LB_HUB_HISTORY_CONCURRENCY` | `1` | 历史请求独立并发槽位 |
| `LB_HUB_UNSUB_GRACE_MS` | `60000` | 退订宽限期，避免抖动重订 |
| `LB_HUB_QUOTE_TTL_MS` | `2500` | 报价缓存 TTL |
| `LB_HUB_STATIC_TTL_MS` | `86400000` | 静态信息缓存 TTL |
| `LB_HUB_HISTORY_CURSOR_CONTRACT` | `unverified` | `unverified` 或 `probed-2026-12-05` |
| `LB_HUB_REGION` | `global` | `cn` 走国内节点（A 股 LV1 实时）；别名 `LONGBRIDGE_REGION` / `LONGPORT_REGION` |
| `LB_HUB_SOCKS5_PROXY` | 空 | 上游出口代理；与 `LB_HUB_UPSTREAM_PROXY` 同时设置时优先生效 |
| `LB_HUB_UPSTREAM_PROXY` | 空 | 上游出口代理（等价别名）。支持 `socks5://`、`socks5h://`、`http://`、`https://`；裸 `host:port` 按 `socks5://` 处理，域名在代理端解析 |
| `LB_HUB_AUTH_MODE` | `auto` | `auto` / `oauth` / `apikey` |
| `LB_HUB_OAUTH_CONFIG_PATH` | `~/.config/longbridge-hub/oauth.json` | OAuth 客户端元数据缓存路径 |
| `LB_HUB_OVERNIGHT_MODE` | `quarantine` | `quarantine`（夜盘 tick 只计数、不入蜡烛序列）或 `synthesize`（合成夜盘 bar） |
| `LONGBRIDGE_PUSH_CANDLESTICK_MODE` | `realtime` | `realtime` 或 `confirmed`；决定流式 `candlestick.isConfirmed` 的推送时机 |
| `LONGBRIDGE_LANGUAGE` | `zh-CN` | `/v1/news` 的默认 `lang`（`zh-CN` / `zh-HK` / `en`） |

---

## 7. 快速自检

```bash
# 1. 存活
curl -s localhost:44130/health | jq '.status, .upstream.recoveryState'

# 2. 鉴权后的账号信息
curl -s -H "Authorization: Bearer $TOKEN" localhost:44130/v1/meta | jq '.ready, .quoteLevel'

# 3. 报价
curl -s -H "Authorization: Bearer $TOKEN" 'localhost:44130/v1/quote?symbols=AAPL.US' | jq '.quotes[0].lastDone'

# 4. K 线
curl -s -H "Authorization: Bearer $TOKEN" 'localhost:44130/v1/kline?symbol=AAPL.US&period=1m&count=5' | jq '.source, (.candles|length)'

# 5. 推流（需 wscat）
wscat -c "ws://localhost:44130/v1/stream?token=$TOKEN"
> {"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}
```
