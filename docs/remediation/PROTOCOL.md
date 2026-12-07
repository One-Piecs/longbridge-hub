# 协议规范 · Reliable v1 草案

以 `docs/reference/mds-v1.2-hub-compatibility.md` 为对照，原报告中的数值型 epoch/sequence 示例不作为新协议契约：V1.2 采用字符串，避免 JS 精度丢失。以下为双方 R0 待确认的具体实现选择，不能认为现有 Hub 已提供。若 MDS 实现有差异，双方冻结契约再编码，记录变更，不单方面修改 MDS。

## 1. Legacy（已有）
`GET /v1/kline`（近期，可能 stream/cache/upstream），`GET /v1/kline/history`（date/offset，count 1–1000），`GET /v1/trading-days`、`/v1/trading-session`、`/health`、`/v1/meta`；`/v1/stream` 下游 WS Bearer 鉴权。保留既有 `subscribe_candlesticks`、ack、candlesticks_snapshot、candlestick 外层 isConfirmed，默认参数及现有字段类型。实际时段为 Intraday/Pre/Post/Overnight，非请求 all/intraday。近期或快照没有逐行确认状态时只预热，不声称历史最终性。

## 2. 新版选择、能力与状态
建议 `GET /v1/stream?protocol=reliable-v1` 显式协商；通过已有 Bearer 鉴权，不将 token 写入 URL。默认无 protocol 时保持 Legacy；不支持的显式版本返回错误或关闭，客户端必须收到并检查 capabilities 后才订阅。Reliable 默认禁用；R0 确认 URI 与 MDS 客户端一致。所有业务帧和控制帧（含 capabilities/ack/snapshot/error/gap/recovery）按 **connection scope** 连续序号；WebSocket ping/pong 不占序号。首帧 capabilities sequence="1"，后续单一 serializer 分配序号；任何需要过滤/合并的事件在分配序号前完成。每次新连接生成唯一 connectionId，streamEpoch 为上游会话不透明字符串（跨 Hub 进程不重复），绝不将其作为数字比较。epoch 改变时旧连接尽力发送 gap（使用旧身份），随后关闭；新连接重新握手，序号从1开始。旧连接帧不能进入新连接状态。该 close-on-epoch-change 选择比原报告更保守，需 R0 双方确认。

**实现状态（Stage 1，已落地）**：`GET /v1/stream?protocol=reliable-v1` 已可选；能力帧为首帧且占用 `sequence="1"`；每连接 `connectionId`（16 字节随机十六进制）与不透明 `streamEpoch`（进程随机前缀 + 上游 epoch，绝不为裸数字）；`hubCommit` 取自二进制真实 ldflags（未注入时为 `unknown`，不伪造）；所有业务/控制帧在单一序列化点打上 `connectionId/streamEpoch/sequence`，`sequence` 为无前导零十进制字符串；ping/pong 不占序号；序号到 `math.MaxUint64` 时关闭连接（1011）而不回绕；legacy（不带 protocol）帧形状与首帧 `welcome` 完全不变；未知 protocol 返回 400。

**实现状态（Stage 2，已落地）**：快照在可靠连接上改为行级包装 `candlestick/isConfirmed/revision/observedAt/quality/finalKnown`（`finalKnown=false ⇒ isConfirmed=false, quality=PROVISIONAL`，未知 `observedAt` 为 `null`），并携带 `watermark`——发送端写占位符 `"<self>"`，序列化器把它替换为**该帧自身**的 `sequence`，因此 watermark 就是发布屏障本身；上游 epoch 变化时，可靠连接先收到可靠形状的 gap（`reason=transport_epoch_changed`、`affectedSymbols=[]`、`rangeKnown=false`、`start/end=null`），再经"排空后关闭"收到 1011 关闭（旧连接不会被用来跨世代拼接序号）；legacy 连接的 gap 仍是 `code=TRANSPORT_EPOCH_CHANGED` 且保持连接。

**实现状态（Stage 3.1，已落地）**：上游重连时向可靠连接先发 `upstream_reconnected`（`recoveryState` + 新 `epoch`），再发 epoch `gap` 并关闭旧连接；`subscription_recovered` 也携带 `epoch`，采集端能把"恢复"绑定到被重建尾部的世代。能力帧补充 `recoveryState` 与 `upstreamEpoch`，新连接握手即可知道当前恢复态；恢复完成（`READY`）时向可靠连接广播 `subscription_recovered`（`recoveryState=READY`、`symbols` 为当前 live 蜡烛序列键），非 `READY` 转换不产生该帧；失效通知按协议分流——可靠客户端收到 `gap`（`reason` 取失效原因、`affectedSymbols` 精确到标的、`rangeKnown=true` 时 `start/end` 为 UTC 半开区间 RFC3339，边界不可证时仍为 `null`），legacy 客户端继续收 `CANDLE_AMBIGUOUS` 错误帧。

features 现声明 `epoch`、`scoped_sequence`、`revision`、`observed_at`、`gap`、`session_filter`、`snapshot_watermark`、`recovery_state`；`reliableUnimplementedFeatures` 为空，但机制与测试保留，防止将来未实现的能力被提前声明。

能力帧包含 protocol、hubCommit、connectionId、sequenceScope="connection"、streamEpoch、sequence、features。features 至少包括 epoch, scoped_sequence, revision, observed_at, gap, snapshot_watermark, recovery_state, session_filter。commit 必须来自真实构建信息，不可伪造。Reliable 连接收到缺失/未知必需能力、身份变化、序列跳跃、同 seq 不同 payload、未知关键帧，必须停止使用实时数据并触发修复；不自动降级。完全相同 scope+seq+payload 可幂等去重。sequence 为无前导零的 uint64 十进制字符串，达到上限前关闭并重连。

## 3. 订阅与快照
订阅 JSON 保持 `{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`。ACK 返回 symbol、period、requestedSession、effectiveSession（旧 session 仍保留）。单 serializer 顺序 ACK→snapshot→后续 delta。snapshot 自己占序号，watermark 定义为该 snapshot 帧的 sequence；表示截至该 publication barrier 的该 series 已纳入快照状态，不意味着其他 series 的行情被包含。快照每行含 candlestick、isConfirmed、revision、observedAt（未知可 null）、quality（PROVISIONAL/CONFIRMED）、finalKnown；若 finalKnown=false，isConfirmed 必须 false，quality=PROVISIONAL。保留原 Legacy snapshot candles 数组语义；Reliable 新行包装只用于显式新协议。snapshot 包含该 series 的已知覆盖范围或 null，不承诺覆盖完整。快照与 staging 若无法证明合并切点（尤其 seed/成交量重叠），发 gap 或断开，不将 watermark 当供应商成交序列。

## 4. 实时事件与控制帧
所有 Reliable 帧的公共字段：type, connectionId, streamEpoch, sequence。candlestick 额外 symbol/period、isConfirmed、revision（非负安全整数）、observedAt（实际 Hub 观察/生成事件的 UTC RFC3339，不是理论 bar close）、quality、candlestick。`time` 是 Unix 秒，`timestamp` ISO UTC，两者必须相同；volume 非负整数；actual session 保留原四个值，unknown 在可靠模式隔离并发 gap。bar identity = symbol + period + actualSession + openTime；revision 只在相同 epoch 内有意义，不能跨世代比较。confirmed 可被后来 revision 修订，不得被称作 VERIFIED。禁止将历史接口重建的 observedAt 伪装成历史实际可用时间。

gap 包含 reason、affectedSymbols（空表示未知/全相关）、rangeKnown、start/end（UTC 半开区间，unknown 时 null）；若只知道断线发现时刻不能猜精确开始，扩大至最后已知安全点。上游溢出/连接变化/迟到不确定/日历过期/seed冲突均可触发。`upstream_reconnected` / `subscription_recovered` 带当前 recoveryState（DEGRADED/RECONNECTING/RESUBSCRIBING/RECOVERING/READY）；后者应含 symbol/period 与恢复 generation。READY 仅传输正常，不表示补数成功。恢复消息可由新连接在订阅后获得；若旧连接关闭丢 gap，MDS 从 durable 锚点保守修复。

详见 `tests/fixtures/reliable-events.json`（合成事件流）和 `tests/fixtures/reliable-frame.schema.json`（公共 envelope 及部分字段形状；完整跨帧断言由测试执行）。MDS 还需 independently 记录 received_at；其 HTTP 内部毫秒与 Hub 秒不可混用。

## 5. 历史接口扩展
拟增加 `contract=strict-v1` opt-in，不改变 Legacy 默认。

2026-12-05 的真实探测（`docs/remediation/docs/upstream-probe-2026-12-05.md` P4/P5/P8/P11）已确定两个维度：游标文本按**市场本地时区**解释且 DST 感知，锚点分钟 **inclusive**。因此新增声明开关 `LB_HUB_HISTORY_CURSOR_CONTRACT`：默认 `unverified`（timezone/boundary 仍 UNKNOWN、strict 仍 503）；置为 `probed-2026-12-05` 后契约回显 `timezone=market-local`、`boundary=inclusive`、`version=probed-2026-12-05`、`evidence=probe-2026-12-05`，并**允许** `contract=strict-v1`。strict 额外要求显式 `mode=date|offset`、offset 必带 `datetime`、date 要求 `start<=end`、拒绝混用参数。`mode=date` 要求 start/end 严格日历日期且 start<=end，拒绝冲突 offset 参数；offset 必须带 datetime、forward=true/false、count 1–1000（默认值需文档确认），时间格式与市场时区在真实探测后确定。UTC timestamp 不直接截字符串当交易所游标。拒绝无法表示的秒精度或明确规范化并返回规范值。合法短页仍 UNKNOWN。nil packet 期望响应时返回可识别上游错误；decode、权限、429/301606/301607保留错误码，不能返回空成功。metadata 新增字段不删除旧数组：requestId、requestedRange、returnedMinTime/MaxTime（Unix 秒或 null）、returnedCount、cursorTimezone、boundary（inclusive/exclusive/UNKNOWN）、contractVersion、coverageStatus="UNKNOWN"。date 模式可能截断，offset 只负责一页；MDS 必须按真实边界推进、过滤、去重和校验集合差。未探明时区/包含语义或权限时 G-H 不通过。health 现有 historyUnsupportedUntil 是 Unix 毫秒，不等于供应商正式配额恢复时间。

## 6. 兼容和发布验证
Legacy golden fixture 保留字段、类型、默认语义；时段泄漏修复属于正确性更正，应在 changelog 明示。Reliable 只在 G-R 授权后启用，legacy provisional 需 G-L 独立 opt-in。所有例子都是合成数据，不能代替真实协议探测；双方更新 MDS v1.2 适配与契约文档须由用户授权。
