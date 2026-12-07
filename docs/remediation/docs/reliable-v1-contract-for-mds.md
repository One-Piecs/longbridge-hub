# Reliable v1 契约对照表（交 MDS 冻结用）

范围：**本仓库已实现并用测试断言的 Hub 侧行为**。凡未标"已实现"的都不在本表内，Hub 不声称。
协议背景见 `PROTOCOL.md`；实现记录见 `docs/r1-progress.md`；全部例子为合成数据。

- 协商方式：`GET /v1/stream?protocol=reliable-v1`（缺省 = legacy，逐字段不变；未知协议 400）
- 鉴权：`Authorization: Bearer <token>`（**不放 URL**）
- Hub 侧证据：`make verify` exit 0；reliable 组 13 个测试（见 §10）

## 1. 公共 envelope

| 字段 | 类型 | 规则 |
|---|---|---|
| `connectionId` | string | 每连接随机 128bit 十六进制；同一连接内恒定 |
| `streamEpoch` | string | 不透明：`<进程随机八字节hex>-<上游epoch>`；**绝不为裸数字**，不得跨进程比较 |
| `sequence` | string | 无前导零十进制 uint64；**每连接**从 `"1"` 开始递增 |
| `type` | string | 帧类型 |

不占序号：WebSocket ping/pong 控制帧，以及应用层 `{"action":"ping"}` → `pong`。

## 2. 能力帧（首帧，`sequence="1"`）

| 字段 | 值 |
|---|---|
| `type` | `capabilities` |
| `protocol` | `reliable-v1` |
| `hubCommit` | 二进制真实构建 commit；未注入时为 `unknown`（不伪造） |
| `clientId` / `maxSubscriptions` | 数字 |
| `sequenceScope` | `connection` |
| `recoveryState` | `CONNECTED`/`DEGRADED`/`RECONNECTING`/`RESUBSCRIBING`/`RECOVERING`/`READY`/`UNKNOWN` |
| `upstreamEpoch` | 数字（上游传输世代计数） |
| `features` | 见下 |

```json
{"type":"capabilities","protocol":"reliable-v1","hubCommit":"unknown","clientId":1,
 "maxSubscriptions":480,"sequenceScope":"connection","recoveryState":"CONNECTED",
 "upstreamEpoch":7,"features":["epoch","scoped_sequence","revision","observed_at",
 "gap","session_filter","snapshot_watermark","recovery_state"],
 "connectionId":"<hex>","streamEpoch":"<hex>-7","sequence":"1"}
```

`features` 与实际服务**严格一致**（有测试断言集合相等）：`epoch`、`scoped_sequence`、`revision`、`observed_at`、`gap`、`session_filter`、`snapshot_watermark`、`recovery_state`。

## 3. 顺序与 watermark

- 单序列化器：`sequence` 分配与入队在同一把锁内完成 ⇒ **线上顺序恒等于序号顺序**。
- 订阅响应顺序固定：`capabilities` → `ack` → `candlesticks_snapshot` → 后续 `candlestick`。
- **`snapshot.watermark` = 该快照帧自身的 `sequence`**（发送端写占位符，序列化器替换），语义为"截至该发布屏障，该 series 已纳入快照"。不承诺其他 series 也包含。
- 快照帧另带 `symbol`、`period`、`session`。

## 4. 行级语义

可靠快照的 `candlesticks` 是**包装对象**数组（legacy 是裸 candlestick，两者不可混用）：

| 字段 | 规则 |
|---|---|
| `candlestick` | 原始 K 线：`time`(Unix 秒)、`timestamp`(UTC)、OHLCV、`session`、`revision`、`observedAt`(可为空)、`quality`(可为空) |
| `isConfirmed` | 布尔。**`finalKnown=false` 时必为 false** |
| `finalKnown` | 布尔。仅 `quality==CONFIRMED` 时为 true |
| `quality` | `CONFIRMED` 或 `PROVISIONAL`（未知一律 `PROVISIONAL`） |
| `revision` | 非负整数；**仅在同一 `streamEpoch` 内有意义** |
| `observedAt` | 实际观察/生成时刻 RFC3339；未知为 `null`，**绝不用历史可用时间伪造** |

`revision` 只在同世代单调；epoch 切换后 Hub 会重建聚合状态，序号从 0 重新开始（`TestRevisionRestartsAfterEpochChange`）。

## 5. gap 帧

两种来源，同一 `type`、不同字段组合：

| 来源 | `reason` | `affectedSymbols` | `rangeKnown` | `start`/`end` |
|---|---|---|---|---|
| 上游失效（溢位/日历/迟到/矛盾） | `overflow`、`calendar:<cause>`、`late_out_of_window`、`candlestick_ambiguous` 等 | `[symbol]` | 可定界时 true | UTC 半开区间 RFC3339 `[start, end)`；不可定界为 `null` |
| 上游 epoch 变化 | `transport_epoch_changed` | `[]`（该帧不以标的定界） | `false` | `null` |

```json
{"type":"gap","reason":"calendar:stale","affectedSymbols":["SOXL.US"],
 "rangeKnown":true,"start":"2026-12-04T14:30:00.000Z","end":"2026-12-04T14:32:00.000Z",
 "connectionId":"<hex>","streamEpoch":"<hex>-7","sequence":"7"}
```

`end` 是"首个无法对账的观测时间"，不是猜测的缺口长度；只知道发现时刻时不猜起点，直接 `null` + `rangeKnown=false`。

## 6. 恢复与关闭

| 事件 | Hub 行为 |
|---|---|
| 上游重连（新世代） | 先发 `{"type":"upstream_reconnected","recoveryState":"<state>","epoch":N}`，随后 epoch `gap`，再以 1011 关闭旧连接 |
| 恢复到 `READY` | 广播 `{"type":"subscription_recovered","recoveryState":"READY","epoch":N,"symbols":["SOXL.US:1m",...]}`（只声明**传输**恢复） |
| 非 READY 转换 | 不发帧（避免把中间态当结论） |
| 上游 epoch 变化 | 可靠连接先收 §5 的 epoch gap，随后被 **1011** 关闭（先排空写队列再关，保证 gap 送达）；必须重新握手 |
| `sequence` 达 `MaxUint64` | 关闭 1011，**不回绕** |

## 7. Hub 侧 fail closed（不静默降级）

- 未知 `protocol` → 400；`connectionId`/`streamEpoch` 生成失败 → 1011 关闭（不用弱随机补齐）。
- 快照切点不可证（seed/成交重叠）→ **不发快照**，发 `error{CANDLE_BOOTSTRAP_UNCERTAIN}` 或可靠 gap。
- 日历过期/缺失/区间外/未知时段 → 不确认，按 §5 gap 报。
- 同 revision 但内容矛盾 → 不择一：series 标 uncertain + 可靠 gap / legacy 错误帧。
- 下游可靠帧写不进去 → 尽力发 `DOWNSTREAM_OVERFLOW` gap 后 1013 关闭。

## 8. 明确不承诺（MDS 必须自己做）

- 不承诺 exactly-once，不承诺供应商成交完整；`CONFIRMED` ≠ `VERIFIED`。
- 无供应商 wire 序列，因此**无法探测供应商内部静默丢包**：即使 READY 也必须历史复核。
- `revision` 不跨 `streamEpoch` 比较；`streamEpoch` 不做数值比较。
- 不持久化任何锚点/DIRTY 状态；重启后 301607 守卫遗忘（`health.historyGuard.restartSemantics=UNKNOWN`）。
- 历史接口只负责**单页**；推进、去重、集合差、checkpoint 全在 MDS。

## 9. 待 MDS 确认（请逐条回复编号）

| # | 问题 | Hub 当前取值 |
|---|---|---|
| Q1 | `sequenceScope=connection` 是否可接受？（备选：`stream` 全局） | connection |
| Q2 | snapshot `watermark` 语义是否就是"该帧自身 sequence"？ | 是 |
| Q3 | 行包装字段名 `finalKnown` / `isConfirmed` / `revision` / `observedAt` / `quality` 是否按 §4 冻结？ | 按 §4 |
| Q4 | gap 的 `start` 是否接受 `null`（未知边界）而非猜值？ | 接受 null |
| Q5 | epoch 变化时"gap 后关闭旧连接"是否同意（保守方案）？ | 关闭 1011 |
| Q6 | `subscription_recovered.symbols` 用 `symbol:period` 键、并附 `epoch` 是否可接受？ | `SOXL.US:1m` + epoch |
| Q7 | 历史契约声明开关 `LB_HUB_HISTORY_CURSOR_CONTRACT=probed-2026-12-05` 是否可作为 MDS 侧放行严格模式的前提？ | 默认 unverified |
| Q8 | 301607 守卫跨重启的语义（不伪造恢复时间）是否按 `UNKNOWN` 处理？ | UNKNOWN |

## 10. 契约 → 测试映射

| 契约条目 | 测试 |
|---|---|
| §2 能力帧为原帧且字段集固定 / features 与实际一致 | `TestReliableCapabilitiesIsFirstFrame`、`TestReliableCapabilitiesFieldSet` |
| §1/§3 连续序号、apply-ping 不占号 | `TestReliableSequenceIsContiguous`、`TestReliablePongDoesNotConsumeSequence` |
| §6 序号耗尽关闭 | `TestReliableSequenceExhaustionClosesSocket` |
| §3/§4 watermark 与行级最终性 | `TestReliableSnapshotCarriesWatermarkAndRowFinality` |
| §5 gap 带区间；legacy 错误帧不变 | `TestReliableInvalidationGapCarriesRange`、`TestLegacyInvalidationKeepsErrorFrame` |
| §6 epoch gap 后关闭 / legacy 保持 | `TestReliableEpochChangeSendsGapThenCloses`、`TestLegacyEpochChangeKeepsLegacyGap` |
| §6 恢复帧 | `TestReliableSubscriptionRecoveredFrame`、`TestReliableUpstreamReconnectedBeforeGap`、`TestSubscriptionRecoveredCarriesEpoch` |
| legacy 无 envelope | `TestLegacyStreamHasNoReliableEnvelope`、`TestLegacySnapshotKeepsBareRows` |
| §7 未知协议 | `TestUnsupportedStreamProtocolRejected` |

复现：

```sh
GOPROXY=off go test ./hub -run 'TestReliable|TestLegacy' -count=1 -v
make verify   # gofmt + go mod verify + go vet + go test -race + 五目标构建 + diff 检查
```
