# Hub 兼容协议与能力协商 · v1.2

审查基线 `8901898748f66d278f2ef680bc9fc1d8748c13d7`。原始证据见 [hub-code-review.md](hub-code-review.md)。此文件区分**已有协议**和**拟议可靠协议**，不暗示 Hub 已修复。M0 必须核对实际部署 commit 与审查版本差异。

## 1. 已有协议 / Legacy

| 项目 | 已读源码契约 | 适配要求 |
|---|---|---|
| 历史 | `/v1/kline/history` date/offset，offset count 1–1000 | 不假定 date 完整或 cursor inclusive；实测后才启用 G-H |
| 近期 | `/v1/kline` 可能 source=stream/cache/upstream | 不能当作最终历史，不以 length 判定新鲜度 |
| 实时 | `/v1/stream`，action=subscribe_candlesticks | 认证 Bearer；订阅 JSON、ACK、snapshot、错误实际测试 |
| candle | `time` Unix 秒、`timestamp` ISO UTC | 交叉验证、溢出检查，统一内部 UTC；MDS HTTP 输出毫秒 |
| 额度 | `historyUnsupportedUntil` Unix 毫秒 | 与 candle.time 不混用；未提供恢复时间不能猜测 |
| 时段 | Intraday/Pre/Post/Overnight | 映射 RTH/PRE/POST/OVERNIGHT；未知值隔离；Hub 可能把未知 proto 映射 Intraday，需日历交叉检查 |
| 订阅 | symbol:period 共享，all 升级 | 永远逐行校验；非 RTH 过滤并记录，ACK/session 不是证据 |
| 确认 | push 外层 isConfirmed；snapshot/recent 无逐行 final | 未确认及 snapshot/recent 只预热；仅显式确认且已结束行可暂存 |
| 健康 | Meta 有 TTL；上下游 WS 没有连续性保证 | 不把 health=ok、ping/pong 或 ACK 当作无丢包证明 |

Legacy 默认历史-only。Collector `enabled=false`；只有 G-L 通过、`legacy_provisional_opt_in=true`、明确接受暂定数据语义才允许自动持久化 CONFIRMED。每个活跃交易时段开始前先写入持续污染保护记录（范围可覆盖整个预定 session，包括未结束部分；复核只取已结束时段），关闭前完整复核。重启/断线保守检查最近3交易日并扩大至最后未复核起点；无法确认中断开始则覆盖所有未复核活跃区间。定时对账不能证明无静默丢包，不能自动升级 VERIFIED。

```json
{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}
```

上述 action 来源于审查源码，完整握手仍在 M0 真实联调。ACK/snapshot 与 delta 可能交错，初始 snapshot 不覆盖更高质量行；缓冲有界，溢出即降级、标污染、重连修复。

## 2. Reliable v1（拟议契约，待 Hub 独立整改）

不假定存在新的 Hub endpoint。M0/R0 联调时双方冻结 capability 握手方式（可在现有 WS 增量协商，或显式新版本），需同时核验版本、部署身份、以下能力和真实故障测试。未知 capability、字段缺失、错误 scope、版本变化或 gate 证据失效均停止实时采集并标污染；**禁止自动降级**。历史接口单独受 G-H 控制，不随实时门禁停服。

建议逻辑握手对象（字段及类型必须双方确认，非当前 Hub 响应）：

```json
{"type":"capabilities","protocol":"reliable-v1","hubCommit":"example-pinned-commit","connectionId":"conn-1","sequenceScope":"connection","streamEpoch":"42","features":["epoch","scoped_sequence","revision","observed_at","gap","snapshot_watermark","recovery_state","session_filter"]}
```

- sequence 用十进制字符串传输（Go 解析 uint64）；按已协商的 connection scope 连续递增，覆盖全部需要检查的已发送业务及控制帧；心跳若不占序号需明确。客户端过滤在检查连续性之后进行。全局上游序列不得直接当作下游过滤序列。epoch 为不透明字符串；跨进程、跨 connectionId、epoch 变化不比较数值大小。
- 断线、epoch 变化、sequence 跳跃、同 seq 不同 payload、未知 scope、缺关键字段、buffer/writer overflow 均是污染事件；只有同 scope 同 seq 同 payload 可去重。旧连接消息不得覆盖新连接数据。
- ACK 区分 requestedSession/effectiveSession；snapshot 带行级 final、revision、watermark 及已知覆盖范围。按 snapshot barrier 合并缓冲；未知或不连续切点则整段污染。未确认更新允许在**分配序号之前**合并；已分配关键帧不得静默丢弃，无法发送时显式 gap 或断开。
- revision 仅在协议定义的 bar identity + epoch 内比较，不跨世代决定优先级；VERIFIED 历史始终优先。observedAt 是 Hub 真实观察时间，本地 received_at 另记，不能回填成 bar close。

```json
{"type":"candlestick","symbol":"SOXL.US","period":"1m","connectionId":"conn-1","streamEpoch":"42","sequence":"9812","revision":1,"observedAt":"2026-12-03T14:31:02Z","isConfirmed":true,"quality":"CONFIRMED","candlestick":{"time":1796308200,"timestamp":"2026-12-03T14:30:00Z","session":"Intraday","open":45.0,"high":45.2,"low":44.9,"close":45.1,"volume":1200}}
```

```json
{"type":"gap","connectionId":"conn-1","streamEpoch":"42","sequence":"9813","reason":"UPSTREAM_OVERFLOW","affectedSymbols":["SOXL.US"],"start":"2026-12-03T14:30:00Z","end":"2026-12-03T14:33:00Z","rangeKnown":true}
```

`rangeKnown=false` 时 start/end 可空；保守扩大到所有相关 series 的未复核时段。`upstream_reconnected`、`subscription_recovered` 控制事件含相同身份与 scope、当前恢复状态；传输 READY 不代表历史验证。仅真实历史查询加质量/日历检查能产生 VERIFIED。快照发布门禁相同。

## 3. 客户端状态机及故障边界

DISABLED → STARTING（先记录 durable session/修复锚点）→ RECOVERING（订阅、缓冲、校验）→ READY（仅传输）→ DEGRADED（中断或门禁失效、标 DIRTY）→ RECOVERING/STOPPED。退出前先停止接收再 drain writer，未提交范围保留修复起点。进程被 kill 或磁盘故障无法记录本次 gap 时，从未正常结束的 durable session 起点恢复；不能仅从最大已存 timestamp 推断数据完整。没有 durable 锚点，禁止开始采集。

M0 输出 `docs/hub-contract.md`：实际 commit、SDK/接口、探测输入/输出脱敏样例、时间边界、scope、许可及历史权限、失败证据；`data/hub-gates.json` 是部署验收证据，不提交 Git；仅配置路径存在或人为改 PASS 不构成有效门禁。
