# 上游真实探测记录 · 2026-12-05

状态：**已执行**（用户显式授权）。范围限于只读的元数据、交易日历与历史 K 线；未做任何账户/交易操作、未注入故障、未耗尽额度。

脱敏约定：不记录 access/refresh token、OTP、memberId、clientId、完整上游 payload；只记录状态码、耗时、行数、时间戳与字段形状。

## 1. 身份与配置

| 项 | 值 |
|---|---|
| 被测二进制 | 本仓库 HEAD 构建（`go build ./cmd/longbridge-hub`），进程内自报 epoch=1 |
| 依赖 | `google.golang.org/protobuf v1.36.12`（与 `go.mod` 一致，未使用临时 modfile 覆盖版本） |
| 认证 | OAuth（已保存的 token 文件，access token 在有效期内），`authMode=oauth` |
| 区域 | `LB_HUB_REGION=cn`（与既有部署一致） |
| 端口 | 独立探针实例 `127.0.0.1:44131`；既有实例（44130）未触碰 |
| 规模 | 全程 **26 次** vendor wire 命令（五段探针会话，含 1 次实时订阅），无 301606/301607，无退避，`historyGuard.active=false` |

## 2. 探测项与结果

### P1 连接与元数据（1 次 wire）

`GET /health` → 200，3.3 ms
`status=ok`、`authMode=oauth`、`upstream.status=connected`、`ready=true`、`epoch=1`、`recoveryState=CONNECTED`、`recoveryAttempts/Failures` 未出现（零值省略）。

### P2 交易日历（1 次 wire）

`GET /v1/trading-days?market=US&begin=2026-11-25&end=2026-12-04` → 200，34 ms，返回可以解析的交易日集合（日历链路可用，未做完整性核对）。

### P3 历史单页（date 模式，1 次 wire）

`GET /v1/kline/history?symbol=SOXL.US&period=1m&adjust=none&session=intraday&mode=date&start=2026-12-04&end=2026-12-04&count=1000` → 200，119 ms

| 观测 | 值 |
|---|---|
| 行数 | **390** |
| 首/末 `candle.time` | `2026-12-04T14:30:00Z` / `2026-12-04T20:59:00Z` |
| 交易所本地时间 | 09:30–15:59 ET（EST，UTC−5） |
| 步长 | 全页唯一 60 秒，无缺口、无重复、无错序 |
| `session` | 全部 `Intraday`（未混入 Pre/Post） |
| `metadata` | `requestedCount=1000, returnedCount=390, truncated=true, firstTime/lastTime = min/max` |
| `quality`/`revision`/`observedAt` | 均未出现（历史行不携带确认语义，符合预期） |

结论：真实 RTH 一日恰好 390 行，Hub 的单页 metadata 与真实行数一致；`truncated=true` 只表示"少于请求数"，不表示该日不完整。

### P4 游标语义 · 冬令时（H10 首个真实证据，2 次 wire）

`mode=offset&datetime=2026-12-04T15:58:00&count=2`

| forward | 返回行（UTC） | 说明 |
|---|---|---|
| `true` | 20:58、20:59 | 锚点 15:58 ET 被**包含**，向未来走 |
| `false` | 20:57、20:58 | 锚点被**包含**，向过去走；`count=2` 含锚点 |

两页的 close/volume 与 P3 同日同 identity 完全一致（无重复计数、identity 未漂移）。

### P5 游标语义 · 夏令时（1 次 wire）

`mode=offset&datetime=2026-06-15T15:58:00&forward=true&count=2` → 19:58、19:59 UTC。

同样是"15:58"，六月对应 UTC−4（EDT），十二月对应 UTC−5（EST）。说明 `datetime` 的裸时间戳按**市场本地时区**解释，且跟随 DST 切换，而不是固定偏移、也不是 UTC。

### P6 休市日空页（1 次 wire）

`mode=date&start=2026-12-05&end=2026-12-05`（周六）→ **200**，`candles=[]`、`returnedCount=0`、`truncated=true`，无错误码。

结论：空页与"确实无数据/权限受限/范围越界"在供应商侧不可区分，Hub 保持"空页不判 COMPLETE"的策略是正确的。

### P7 节假日空页（1 次 wire）

`mode=date&start=2026-11-26&end=2026-11-26`（感恩节休市）→ 200，0 行，`truncated=true`，无错误。与 P6 周末空页同形：节假日、周末、越界、权限在响应上不可区分。

### P8 count=1 与锚点（1 次 wire）

`mode=offset&datetime=2026-12-04T14:30:00&forward=true&count=1` → 1 行，正是 14:30 ET 那根（19:30 UTC），`truncated=false`。再次确认 inclusive 语义与 count=1 的最小页。

### P9 提前收市（1 次 wire）

`mode=date&start=2026-11-27&end=2026-11-27`（US 半日市，13:00 ET 收盘）→ **210 行**，14:30–17:59 UTC = 09:30–12:59 ET，唯一步长 60 秒，`session` 全部 `Intraday`。

与仓库内 `schedUS.halfTradeSessions[Intraday] = 09:30–13:00` 完全一致：半日市 3.5 小时 = 210 根。这是 `TestFinalizeDueShortTailAndLunchBreak` 所用半日表的真实侧印证。

### P10 `session=all` 与页上限（1 次 wire）

`mode=date&session=all&start=2026-12-04&end=2026-12-04&count=1000` → 200，259 ms，返回 **恰好 1000 行**：
`Pre=330, Intraday=390, Post=240, Overnight=40`，覆盖 `2026-12-04T08:20Z → 2026-12-05T00:59Z`。

三点结论：

1. 供应商历史**确实提供** Pre/Post/Overnight 行。Hub 对 `session=all` 透传、对 `intraday` 过滤的行为与真实数据形状一致；Overnight 仍按"未验收时段隔离"处理，不因此放宽确认语义。
2. 日期区间 + `session=all` 的页不按单个 RTH 自然日对齐（跨到次日 00:59Z），因此"日期模式"不能假设页 = 一天的 RTH。
3. **元数据陷阱**：`returnedCount == requestedCount == 1000` 时供应商侧没有任何"还有更多"的信号，`truncated=false` 却被我们此前的定义读作"没少给"。现已修正为新增 `atCap`：页用满强制上限即置位，提醒采集端"未截断 ≠ 完整"。覆盖 `TestHistoryPageMetadataFlagsCapSizedPages`。

### P11 声明 probed 契约后的 strict 模式实跑（2 次 wire）

以 `LB_HUB_HISTORY_CURSOR_CONTRACT=probed-2026-12-05` 重启探针实例后：

| 请求 | 结果 |
|---|---|
| `GET /health` | `historyContract={declared: probed-2026-12-05, timezone: market-local, boundary: inclusive, version: probed-2026-12-05, strictReady: true, evidence: probe-2026-12-05}` |
| `contract=strict-v1&mode=offset&datetime=2026-12-04T15:58:00&count=1` | 200/78ms，1 行 `20:58Z`，`cursor` 回显 probed 三元组 + evidence，`atCap` 未出现（1 行远低于上限） |
| `contract=strict-v1&mode=date&start=end=2026-12-04&count=1000` | 200/93ms，**390 行**（14:30–20:59Z），`truncated=true`，`atCap` 未出现（390 < 1000） |

即：strict 放行后仍是同一条真实数据，游标声明与实测一致；默认部署不声明则保持 503。

### P12 交易日历：半日市与查询跨度（6 次 wire）

| 请求 | 结果 |
|---|---|
| `trading-days US 2026-01-01..2026-12-31` | **400** `UPSTREAM_INVALID_REQUEST`（上游 301600 `too many query days`） |
| `trading-days US 2026-09-01..2026-11-30`（91 天） | 400 同上 |
| `trading-days US 2026-10-01..2026-11-30`（61 天） | 400 同上 |
| `trading-days US 2026-10-15..2026-11-30`（46 天） | 400 同上 |
| `trading-days US 2026-10-25..2026-12-03`（40 天） | **200** |
| `trading-days US 2026-11-01..2026-12-02`（32 天） | **200** |

结论：可接受跨度在 41–45 天之间（本记录只界定到"40 天可、46 天不可"，未继续二分）。

11 月整月响应形状：

```json
{"market":"US","tradingDays":["2026-11-02",...],"halfTradingDays":["2026-11-27"]}
```

- `tradingDays` 19 天，**不含** `2026-11-26`（感恩节）且**也不含** `2026-11-27`（半日市）。
- `2026-11-27` 只出现在 `halfTradingDays`，而 P9 已证明该日真实有 210 根 1m 行。

**由此发现两个真实缺陷（均已修复并加测试）**：

1. **半日市被判为非交易日**：`setCalendar` 只把 `tradingDays` 当交易日集合，`calendarSkipReasonLocked` 查该集合，于是半日市返回 `non_trading_day` 并拒绝合成——恰好是半日表存在的日子。现在半日市按定义并入交易日集合（`halfDays` 仍单独保留用于收盘时刻）。测试 `TestHalfTradingDayCountsAsTradingDay`。
2. **301600 被映射成"未知标的"**：`too many query days` 早先返回 404 `SYMBOL_NOT_FOUND`，把调用方引向不存在的标的 bug。现映射为 400 `UPSTREAM_INVALID_REQUEST` 并保留 `upstreamCode=301600`；301603 仍为 404。测试 `TestUpstreamTooManyQueryDaysIsNotASymbolError`。修复后实跑：全年/91 天/61 天/46 天均返回 400 `UPSTREAM_INVALID_REQUEST`。

### P13 实时订阅帧形状（真实 WS，1 次 subscribe）

`ws://.../v1/stream` + `subscribe_candlesticks SOXL.US 1m intraday`（周六收盘后）：

| 帧 | 内容 |
|---|---|
| `welcome` | 首帧能力/欢迎帧 |
| `ack` | `requestedSession=intraday`、`effectiveSession=intraday`（H06 的请求/生效时段分离在真实链路上可见） |
| `candlesticks_snapshot` | **1000 行**（hub ring 上限），真实种子行覆盖 `2026-12-02T17:20Z → 2026-12-04T20:59Z`，`session` 全 `Intraday`；行内 **没有** `quality`/`revision`/`observedAt` |
| 实时 `candlestick` | 无（周六休市，符合预期） |

种子行不带最终性字段，与"未知最终性的行只能预热、不能当历史确认"一致；收盘后订阅不会产生虚假 tick。

### P14 HK/CN 会话表实测（3 次 wire）

| 请求 | 行数 | 步长 | 首/末（本地） |
|---|---|---|---|
| `700.HK` 1m `2026-12-04` | **331** | `[60, 3660]` | 09:30–16:00 HKT，3660s = 12:00→13:00 午休 |
| `600519.SH` 1m `2026-12-04` | **241** | `[60, 5460]` | 09:30–15:00 CST，5460s = 11:30→13:00 午休 |
| `700.HK` 1m `2026-12-24` | 0 | — | 该日尚未发生（今天 2026-12-05），不作为证据 |

331 与 241 都等于"午休两段分钟数 + 收盘竞价成的 1 根"：
HK 150+180+1、CN 120+120+1。这与仓库内 `schedHK`（13:00–16:00 带 10 分钟收盘竞价 timeout）和 `schedCN`（13:00–15:00 带 10 分钟 timeout）一致；午休不会被跨桶合并。

HK 12 月的 `halfTradingDays=['2026-12-24','2026-12-31']`，两天都**不在** `tradingDays` 里——与 P12 的美国半日市同一模式，说明"半日市并入交易日"的修复对 HK 同样必要。

### P15 HK 半日市实测（2 次 wire）

先取 2 月日历：`halfTradingDays=['2026-02-16']`（农历年廿九半日市），再取该日 `700.HK` 1m 页面：

| 观测 | 值 |
|---|---|
| 行数 | **151** |
| 步长 | 全部 60 秒（无午休段） |
| 时间范围 | 09:30–12:00 HKT |

151 = 09:30–11:59 的 150 根 + 12:00 收盘竞价 1 根，与 `schedHK.halfTradeSessions`（09:30–12:00 + 10 分钟 timeout）完全吻合。该日只出现在 `halfTradingDays`，若不做 P12 的并集修复，真实半日市会被判 `non_trading_day` 而完全停止合成。

## 3. 由此确定 / 仍未确定

确定（可用作契约输入）：

- 历史 `candle.time` 是 Unix 秒，`timestamp` 为 UTC RFC3339。
- 1m 行按 60 秒对齐，RTH 一日 390 行。
- offset 游标的 `datetime` 为**市场本地时间（DST 感知）**，对锚点 bar **包含**（inclusive）。
- `forward` 决定行走方向，`count` 含锚点。
- 空页为 200 + 0 行，不携带原因（周末与节假日同形）。
- 半日市（13:00 ET 收盘）为 210 行，与会话表一致。
- `session=all` 会返回 Pre/Post/Overnight 行，且页可按上限截断而 `truncated=false`。
- 交易日历的可接受查询跨度在 41–45 天之间；半日市只在 `halfTradingDays` 中出现。
- 收盘后订阅只产生 `welcome`/`ack`/`candlesticks_snapshot`，种子行无最终性字段。
- HK 正常日 331 行（含午休断裂 + 收盘竞价）、CN 正常日 241 行；HK 半日市 151 行（09:30–12:00），均与仓库会话表一致。
- HK 与美国一样：半日市只在 `halfTradingDays`，不在 `tradingDays`。

仍未确定（本记录不作结论）：

- 严格的"页尾 +1 秒"推进去重语义（MDS 侧集合差）、重复页/重叠页的供应商保证。
- 提前收市、半日、节假日与夜盘的日历完整性（未逐日核对，未取完整年度）。
- 权限与额度边界（LV0/LV1 等级对历史深度的实际限制）、301606/301607 的真实触发阈值。
- 供应商是否提供稳定成交 ID、可靠序列或世代标识（本次范围未涉及实时订阅）。

## 4. 额度记账核对

| 指标 | 观测 |
|---|---|
| `upstream.wireRequestCount` | 7 |
| `rateLimiter.totalExecuted` | 6（Meta/profile 走 wsDo，不经调度器） |
| `wireTokensConsumed` / `historyWireTokensUsed` / `controlWireTokensUsed` | 1 / 5 / 0 |
| `totalRateLimited`、`backoffUntil` | 0 / 0 |
| `historyGuard` | `active=false, persisted=false, restartSemantics=UNKNOWN` |

命令组隔离按设计生效：5 次历史命令全部计入历史桶，订阅类命令不占历史额度。

## 5. 复现方式

```sh
go build -o /tmp/lbhub-probe ./cmd/longbridge-hub
cp <既有 env 文件> /tmp/probe.env   # 仅改 LB_HUB_HOSTS/LB_HUB_PORT，其他保持
/tmp/lbhub-probe serve --env-file /tmp/probe.env
curl -s -H "Authorization: Bearer $LB_HUB_API_TOKEN" \
  'http://127.0.0.1:44131/v1/kline/history?symbol=SOXL.US&period=1m&adjust=none&session=intraday&mode=date&start=2026-12-04&end=2026-12-04&count=1000'
```

探针实例用完即停，既有 44130 实例全程未触碰。

## 10. 2026-12-08 复测（P10a–c）

在部署实例 v2.3.4 上重做了 P4/P5/P8 三个维度（冬令时锚点、夏令时锚点、反向包含），结论不变：
游标文本按市场本地时区解释并跟随 DST、锚点在双向都包含。详见
`docs/remediation/docs/history-contract-recheck-2026-12-08.md`。
