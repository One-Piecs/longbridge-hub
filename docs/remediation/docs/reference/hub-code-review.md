# Longbridge Hub 源码审查报告

**版本：1.0 | 2026-12-05 | 结论：有条件接入，禁止直接将实时推送作为最终历史事实数据**

- 仓库：[One-Piecs/longbridge-hub](https://github.com/One-Piecs/longbridge-hub)
- 固定审查版本：[8901898748f66d278f2ef680bc9fc1d8748c13d7](https://github.com/One-Piecs/longbridge-hub/tree/8901898748f66d278f2ef680bc9fc1d8748c13d7)
- 范围：K线合成、历史查询分页、交易时段、限流与并发、上下游WS恢复，以及 market-data-service v1.1 的接入约束。
- 方法：GitHub 源码静态审查、调用链追踪、现有测试名称及部分实现检查。未运行仓库测试、未真实连接 Longbridge，未提交仓库改动；本地环境无法解析 github.com，不能直接克隆执行全量测试。以下“确定”表示代码路径可直接推导，不代表已在生产复现；“待验证”表示依赖外部协议或并发触发条件。

## 1. 摘要和决策

现有 Hub 的单上游连接复用、引用计数、按 symbol 串行订阅、取消回滚、有限队列、心跳、历史 date/offset 请求及额度保护值得保留。问题在于实时展示的最佳努力语义并不能满足持久化系统对完整、可追溯、可恢复的要求。

| 范畴 | 评价 | 接入条件 |
|---|---|---|
| 历史接口 | 有条件可用 | 分页、边界、会话、当日末尾完整性须由数据服务验证 |
| 实时合成 | 展示可用；历史不合格 | CONFIRMED 仅作为暂定值，必须历史复核 |
| 时段 | 需要整改 | 显式 intraday、实际行 session 校验；定期更新日历 |
| 并发与限流 | 基础较好 | 按实际 wire 请求限流，防止历史任务抢占关键资源 |
| 上游断线 | 订阅恢复不等于数据恢复 | 增加 epoch、失败状态、重订阅及补数 |
| 下游断线 / 慢消费者 | 不满足可靠采集 | 不允许静默丢关键帧；客户端自行重连和补数 |
| 最终回测 | NO-GO（直接消费 WS） | VERIFIED + 覆盖完整 + 不可变快照后才准入 |

不要求 Hub 内嵌 DuckDB，不要求承诺 exactly-once WS；以“可检测的中断 + 幂等回源修复 + 最终一致性”为目标。P0 是开启自动实时持久化或宣称数据完整前的门禁，不阻塞独立数据服务 Mock、数据库与历史接口开发。

## 2. 问题索引

| ID | 等级 | 问题 | 证据属性 | 主要责任 |
|---|---|---|---|---|
| H01 | P0 | K线确认依赖同 session 下一根，尾盘可能长期不确认 | 确定 | Hub + 数据服务 |
| H02 | P0 | 上游 pushCh 满时静默丢新包 | 确定 | Hub |
| H03 | P0 | 下游慢消费者静默丢帧，包括确认/ACK | 确定 | Hub + Collector |
| H04 | P0 | 上游重连只恢复订阅，忽略失败，无缺口修复 | 确定；SDK行为需联调 | Hub + Collector |
| H05 | P0 | 晚到成交丢弃、同分钟乱序影响 Close、重复成交累加 | 代码确定；重复触发依赖协议 | Hub |
| H06 | P0 | intraday/all 订阅升级后下游不按请求时段过滤 | 确定 | Hub + Collector |
| H07 | P0 | recent/WS snapshot 缺少行级确认，可能含未完成或陈旧K线 | 确定契约缺口 | Hub + 数据服务 |
| H08 | P0 | 订阅 bootstrap 非原子，快照可覆盖已推送更新 | 并发时序风险 | Hub |
| H09 | P0 | 历史查询仅一页、无覆盖及完整性声明；空响应风险 | 确定契约缺口 | 数据服务 + Hub |
| H10 | P0 | 历史游标为无时区日期分钟，边界包含关系未确认 | 确定格式；语义待验证 | 数据服务 + Hub |
| H11 | P0 | 半日历仅首次成功加载，长期运行会过期；夜盘业务日缺失 | 确定路径 | Hub + 数据服务 |
| H12 | P1 | 订阅/重订阅和复合请求的实际 wire 限流不统一 | 确定路径 | Hub |
| H13 | P1 | Singleflight 共享首请求 context 与优先级 | 确定 | Hub + 数据服务 |
| H14 | P1 | 严格高优先级、共享队列与退避造成饥饿/阻塞 | 负载触发 | Hub + 数据服务 |
| H15 | P1 | 成交分类、占位OHLC、跨 session 插入及未知时段映射 | 部分确定，语义待验证 | Hub |

## 3. 实时K线合成专项

### H01 — 收盘确认与数据最终性（P0）

证据：[candlestick_agg.go:593–747](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/candlestick_agg.go#L593-L747)、[upstream_longbridge.go:1344–1352](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L1344-L1352)。

`mergeTick` 以实际交易时段为 tail key，只有 `barTime > tail.candle.Time` 才把上一根交给 `appendNewBar` 生成 `IsConfirmed=true`。同一时段结束不会自然触发下一根；Eod quote 被直接忽略。正常美股最后一根 RTH 1m 为 15:59，16:00 后进入 Post，不能保证 15:59 在当日确认；可能直到次日 RTH 才确认。低流动性时分钟确认也可能延迟或跳过。

整改：引入基于交易日历的 bar close watermark 和可配置迟到宽限，定时处理尾部、提前收市和 session 切换；禁止在缺乏成交证据时凭空生成 bar；迟到修订要有版本或 dirty 事件。`isConfirmed` 仍只是合成状态。数据服务按日收盘复核，不能靠 confirmed 数量宣称 COMPLETE。

测试：15:59 最后一笔后无新成交；13:00 提前收盘；跨 session、跨日、稀疏成交，均应在约定时限内确认已有 bar 或明确未完整。记录 actual available_at，不允许把迟到确认时间回填为历史收盘时点。

### H02 — 上游推送队列静默丢包（P0）

证据：[upstream_longbridge.go:1316–1336](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L1316-L1336)。`enqueuePush` 的 select default 无操作；实际丢弃新进入的 packet，不是注释所说的 drop oldest。没有在该路径记录丢包、受影响区间或通知订阅者。

影响：一笔成交丢失未必造成缺少整根分钟K线，可能只是成交量、最高价或最低价偏小，单靠 expected_bars 无法发现。推送处理路径还可能同步调用 refreshHalfDays，进一步增加积压风险（1357–1362、1384–1389）。

整改：有限队列仍保留；按事件类型计数，队列溢出时标记 upstream epoch 的 affected range 为 dirty，并向下游通知 gap/断开可靠采集连接。不要无界扩大队列或阻塞 SDK 回调；交易日历更新移出 push worker。受影响区间由历史接口复核后清除 dirty。

测试：小队列 + 暂停 worker + 连续注入超过容量的成交，验证 drop counter、dirty 标记、Collector 收到中断并触发补数；验证历史高峰不导致无限内存增长。

### H05 — 乱序、迟到与重复成交（P0）

证据：[candlestick_agg.go:608–692](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/candlestick_agg.go#L608-L692)、[candlestick_agg.go:867–881](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/candlestick_agg.go#L867-L881)。

当 barTime 小于 tail 时直接 return nil；同一分钟内 Close 直接赋值为到达的 price，Volume += volume。未看到成交身份去重或成交时间顺序约束。若上游乱序，收盘价可能倒退；若重放相同成交，成交量会重复累加。仅秒级时间戳不足以唯一标识成交，同秒同价同量可能是合法独立成交，不可简单 hash 去重。

整改：若协议提供 sequence/trade ID，保留并用于去重与时间排序；没有可靠身份时不得宣称精确去重，维护有界迟到窗口，旧 bar 标记 dirty 并历史复核。对同 bar 内事件按可靠顺序更新 open/close，不能把到达顺序当作交易顺序。seed K线与 first push 的重叠是否造成重复累计需真实协议探测。

测试：同一分钟先到 09:30:50 再到 09:30:10；下一根出现后晚到旧成交；重放有ID事件；无ID合法同值成交。检查 OHLCV 及 dirty 状态。

### H08 — seed、ACK、snapshot 与实时 push 的竞态（P0）

证据：[upstream_longbridge.go:1145–1191](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L1145-L1191)、[subscription_hub.go:754–848](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/subscription_hub.go#L754-L848)、[subscription_hub.go:1324–1346](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/subscription_hub.go#L1324-L1346)。

先查询 initial，再注册 aggregator，再订阅 backing channel；随后把初始 bars 赋给 liveCandles。在此期间已有 backing 订阅或 first push 可能产生更新，handleCandlestickPush 可能在 snapshot 初始化前广播，或在 session upgrade 时合并至随后被 initial 覆盖的 cache。ACK 与 snapshot 分两次发送，期间也可能插入实时事件。没有看到统一 snapshot watermark 或 epoch/seq barrier。

整改：建立 SUBSCRIBING → SEEDING → READY 状态；先建立受控缓冲，seed 与 live delta 明确切点，以 sequence/bar revision 原子合并后发布 snapshot，之后按序发布事件。若上游无法提供 seed 对应的精确成交序号，重叠区间必须标记 provisional，历史复核后再最终化。Collector 按主键和质量优先级 upsert，不按接收顺序盲目覆盖。

测试：在 initial HTTP 返回与订阅完成之间注入成交，验证 ACK、snapshot、delta 的顺序以及 live cache 不丢更新；验证升级 all 时不覆盖已确认/已更新条目。

### H15 — 合成细节及跨时段插入（P1）

证据：[candlestick_agg.go:381–413](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/candlestick_agg.go#L381-L413)、[candlestick_agg.go:646–721](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/candlestick_agg.go#L646-L721)、[upstream_longbridge.go:1584–1594](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L1584-L1594)。

- 仅更新成交量的成交在 tail==nil 时直接丢弃；新 bar 可用 prev.Close 作 OHLC 占位，后续第一笔有效价格只修正 Open，High/Low 可能保留并未实际成交的 prev.Close。需明确供应商对 sale condition 的定义，并标记无真实价格的占位值，不能把它们视为真实撮合价格。
- `appendNewBar` 在已有 session tail 时直接插入 tail.index+1。跨交易日切换回另一 session 时，其他 session 的更新可能已经更晚；例如前日 RTH tail 后已有盘后和次日盘前 bar，再添加次日 RTH，直接插入旧 tail 后可能破坏全序。应按时间 + session key 插入并重建受影响索引；测试完整跨日 all session 的严格排序。
- 未识别的 proto session 在 default 被映射 Intraday。需要区分协议定义的正常 RTH 枚举与真正未知值，后者隔离并计数。
- HK/CN 的收市 grace 使用 effectiveSec=endSec（可能生成收市分钟标签），US 16:00 则无 grace；边界成交归属需与历史返回对账。DST 使用本地日期凌晨加绝对 duration，在切换日会存在时钟偏移风险；常规美股交易日通常不在周日 DST 切换，不能直接断言 SOXL 常规盘已经受影响。用时区感知的本地时钟构造及测试覆盖。

## 4. 历史查询与分页专项

### H09 — 有分页能力，不等于覆盖完整（P0）

证据：[server.go:285–379](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/server.go#L285-L379)、[gateway.go:342–389](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/gateway.go#L342-L389)、[upstream_longbridge.go:763–819](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L763-L819)、[upstream_longbridge.go:564–597](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L564-L597)。

`date` 和 `offset` 都支持，offset count 在 HTTP 层限制 1–1000；date 模式没有 count 字段传给上游。返回 candles 已排序，但没有 hasMore、nextCursor、requested/effective range、完整性或截断标识。`wsDo` 在 resp 非空而 pkt==nil 时仍返回 nil，此路径若可由 SDK 触发，会被业务层解释为空响应。date 查询起止日期及 start<=end 的组合约束未在所读 handler 明确执行；未知 mode 会进入推断而不是拒绝。是否允许省略 date 参数需以官方协议为准。

建议：Hub 保留薄代理，显式区分 upstream empty、decode/missing packet、权限错误，严格校验 mode 与互斥参数；不要伪造上游未提供的 hasMore。数据服务自行管理 coverage、cursor 和完整性，不能以短页或空页作为结束证据。

分页实现约束：内部 UTC `[start,end)`；adapter 按已验证的上游时区转换；每页稳定排序去重、按实际 session/adjustment 校验、过滤目标范围；取最早合法时间为下一游标（包含边界则重叠去重）；检测无进展，必要时按已探测语义移动一分钟；数据与逐缺口 checkpoint 原子提交；无返回或目标无法覆盖进入 PARTIAL/UNAVAILABLE，禁止 COMPLETE。重试必须遵守 Hub 的 301607 guard。

### H10 — datetime 无时区与分钟精度（P0）

证据：[symbols.go:292–310](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/symbols.go#L292-L310)、[upstream_longbridge.go:1730–1743](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L1730-L1743)。

Hub 直接截取日期及 HH:mm 传 protobuf；没有 UTC→交易所转换。秒被丢弃，日期独立时默认 0000。不能假设把 `candle.time` 转成 UTC 文本就能正确向历史分页。实际参考时间所属时区、inclusive/exclusive、跨日夜盘行为须用真实账户探测。

M0 探测：SOXL 两个已结束 RTH 日期，分别向前/后请求 count 1/2/1000；以响应 unix 秒反推游标口径；连续两页检查相交、并集、边界缺口，横跨夏令时前后、周末、提前收盘。与单日 date 查询交叉校验。失败时禁用生产 backfill，不以猜测替代。

### 历史接口建议契约

保持现有返回格式，新增可选 metadata：requestId、requestedRange、returnedMinTime、returnedMaxTime、returnedCount、cursorTimezone（经验证后）、source、coverageStatus=UNKNOWN（默认）。完整性由数据服务确认；不要将 metadata 中的 min/max 等同于完整覆盖。

## 5. 时段和数据身份专项

### H06 — SessionAll 升级污染 intraday 订阅（P0）

证据：[subscription_hub.go:694–751](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/subscription_hub.go#L694-L751)、[subscription_hub.go:823–848](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/subscription_hub.go#L823-L848)、[subscription_hub.go:1324–1346](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/subscription_hub.go#L1324-L1346)。

内部 key 为 symbol:period；客户端 candleKeys 只记录该 key。若 A 请求 intraday，B 请求 all，entry 升级 all，push 匹配只检查 key，不检查 A 的期望 session，snapshot 同样返回 effectiveSession。HTTP recent 则在 `GetLiveCandlesticks` 要求 cached.session == 请求 session，不一致时回源（892–907）。因此不同接口的过滤语义并不完全一致。

整改：共享 upstream superset，但 ClientSubscription 保留独立 requestedSession；snapshot 和 delta 均按客户端请求过滤，ACK 区分 requested/effective；测试 A/B 订阅顺序、升级、取消、重连。MDS v1.1 临时强制每根 `candlestick.session == Intraday` 并校验日历；不能仅凭 ACK.session 或请求参数写入 RTH。

### H07 — snapshot / recent 缺少行级确认状态（P0）

证据：[types.go:209–227](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/types.go#L209-L227)、[gateway.go:306–339](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/gateway.go#L306-L339)、[subscription_hub.go:892–907](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/subscription_hub.go#L892-L907)。

基础 NormalizedCandlestick 没有 IsConfirmed，只在 push 外层出现；recent 优先读 stream，再读 TTL cache，并且仅验证长度和口径，不验证时间新鲜度、bar final 或覆盖连续性。snapshot 同样返回普通 K线数组。历史 normalizeCandlesticks 直接映射 OHLCV，没有行级最终性字段。

整改：API 兼容增加行级状态及 observedAt/epoch/revision；增加显式 source 选择或 bypass_stream/cache 供复核使用（不是现有接口）；暂时历史复核统一走 history，并按已完成交易时段校验。当前分钟不得写入正式历史，confirmed 也不能提升为 verified。

### H11 — 日历过期、夜盘业务日期和时段边界（P0）

证据：[upstream_longbridge.go:1145–1153](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L1145-L1153)、[upstream_longbridge.go:1247–1257](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L1247-L1257)、[candlestick_agg.go:279–345](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/candlestick_agg.go#L279-L345)、[candlestick_agg.go:785–800](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/candlestick_agg.go#L785-L800)。

refreshHalfDays 只查 now-5 到 now+30；hasHalfDays 仅判断 map 中是否有 market key，没有到期时间。持续运行超过日历覆盖范围后，新提前收市可能无法识别。CandlestickTime 基于日期和硬编码 session spans，没有完整交易日有效性判断；夜盘两个自然日片段不能直接当作两个独立业务日。RTH/盘后边界、夜盘节假日及提前收市实际安排须由版本化日历决定。

整改：定期异步刷新交易日历（覆盖范围、版本、lastRefresh），到期或刷新失败标记 calendar stale；使用实际 symbol/board/交易日适用的 session table；夜盘 business date 通过探测与供应商日历确认。首期只开放 SOXL 常规盘，禁止默认 all。未识别日历区间不声明 COMPLETE。

## 6. 并发与限流专项

### H12 — 逻辑任务限流与 wire 级限流不等价（P1，压力验收前必修）

证据：[gateway.go:118–137](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/gateway.go#L118-L137)、[subscription_hub.go:754–757](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/subscription_hub.go#L754-L757)、[upstream_longbridge.go:1145–1191](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L1145-L1191)、[upstream_longbridge.go:1305–1313](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L1305-L1313)、[config.go:100–103](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/config.go#L100-L103)。

配置默认 6 req/s、burst 6、maxConcurrent 3、queue 200；一次 scheduleWireOperation 内 SubscribeCandlesticks 可包含 static info、日历、seed K线和 subscribe 多个 wire 调用，且 resubscribeAll 直接 wsDo。由此不能将 limiter 的任务计数当成真实上游请求次数，更不能据此断言符合特定接口滚动窗口额度。

整改：将实际 wire operation 计数及对应命令组配额纳入统一调度；外层订阅 lane 负责顺序、内层 wire limiter 负责配额，避免重复嵌套同一 semaphore 导致死锁。历史查询单独限制并发/速率（MDS 初始 workers=1，确认后可升到2；low priority）。保留上游 301606 退避和 301607 guard，不绕过限流，不重新连接规避配额。

### H13 — Singleflight 生命周期和优先级（P1）

证据：[coalescer.go:29–63](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/coalescer.go#L29-L63)、[gateway.go:365–379](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/gateway.go#L365-L379)。

共享执行使用 leader 的 ctx；leader 取消可能使所有等待者失败；后到高优先级请求不能自动提升已在低优先级队列中的 shared call。每个等待者创建 goroutine 等待 WaitGroup，取消后仍要等 leader 完成才能回收。现有去重只是完全相同参数，不是重叠区间去重。

整改：使用独立有截止时间的共享 context + waiter reference/cancellation；共享 done channel；支持排队阶段优先级提升（或明确契约）。MDS 保持 SeriesKey 互斥与区间重新计算，不依赖 Hub 的 Singleflight 达成持久化幂等。

### H14 — 饥饿与关键操作阻塞（P1）

证据：[rate_limiter.go:121–144](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/rate_limiter.go#L121-L144)、[rate_limiter.go:208–218](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/rate_limiter.go#L208-L218)、[rate_limiter.go:278–345](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/rate_limiter.go#L278-L345)。

共享队列满时 high 也被拒绝；严格 high-first 可使 low 长期饥饿；已执行的低优先级任务不可抢占；全局 backoff 可能影响订阅控制面。风险是历史任务饿死或影响实时恢复，并非已证明实时 push 必然阻塞。

整改：为控制面保留有限 queue/slot，历史任务使用单独并发上限，按照上游实际配额共同限流；低优先级采用有界老化/加权公平或明确可延期 SLA。压测报告分别统计实时事件延迟、订阅恢复时间、历史任务等待时间、429和丢包。

现有优点：已有按 symbol 的订阅 lane、取消后 wire 回滚、grace generation 及有界 rollback；不要为改限流破坏这些顺序约束。

## 7. WS 重连和可靠性专项

### H03 — 下游慢消费者丢帧（P0）

证据：[subscription_hub.go:1454–1462](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/subscription_hub.go#L1454-L1462)、[server.go:612–627](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/server.go#L612-L627)。

`sendRaw` 在 buffered amount 过高时直接 return，且忽略 Send error；send queue 满时 Send 返回错误。ACK、snapshot、confirmed 与普通实时帧走同一发送路径，存在无通知丢失的可能。

整改：保留普通展示消费者的 best-effort 模式；可靠采集模式对 confirmed/control 不静默丢弃，无法送达则关闭连接并暴露 overflow 原因或显式 gap。未完成帧允许按 key 合并，禁止无界排队。增加每连接 drop metrics 与 generation/seq；Collector 断开自动重连，按数据库覆盖状态修复，不能只看当前时间最新一根。

### H04 — 上游重连恢复订阅而非恢复数据（P0）

证据：[upstream_longbridge.go:358–360](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L358-L360)、[upstream_longbridge.go:1259–1313](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L1259-L1313)、[upstream_longbridge.go:600–618](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/upstream_longbridge.go#L600-L618)。

AfterReconnected 调用 resubscribeAll，按 channel mask 恢复 directSubs/candleBacking，但所有 wsDo 错误均被丢弃，且 IsFirstPush=false。没有在此路径刷新合成器、填补中断成交、发布 gap 或确认所有订阅恢复。Meta 可能在 TTL 内返回 cachedMeta；健康状态不等于 stream 一定连续。另有重连订阅快照与并发退订的时序风险，应与现有 symbol lane/generation 协调。

建议状态机：CONNECTED → DEGRADED → RECONNECTING → RESUBSCRIBING → RECOVERING → READY。epoch 每次上游会话失效递增；恢复订阅必须检查结果、有限重试并对照当前 desired subscription generation；发布 gap/恢复事件，失效期间旧 live cache 不标记 fresh。READY 表示传输恢复，不代表历史已修复；数据服务仍需核验。

下游连接已有 ping/pong、读写 deadline、断开 RemoveClient（[server.go:504–545](https://github.com/One-Piecs/longbridge-hub/blob/8901898748f66d278f2ef680bc9fc1d8748c13d7/hub/server.go#L504-L545)）；这是连接存活机制，不是回放或断点续传。服务端消息处理使用 context.Background，长订阅阻塞读取循环时可能影响 pong 处理，建议以连接生命周期 + 有界命令队列解耦，保留订阅顺序。MDS 不假定 TCP 在线就无数据缺口。

## 8. 推荐协议增量（拟议，尚未实现）

保持原 v1 API 字段兼容，新增 capability 握手和可选 reliable collector 模式；如破坏兼容性，使用新版本。sequence 建议按连接及明确作用域递增，不能仅用全局上游序列判断过滤后下游缺口；epoch 变化无条件触发重新核验。

```json
{
  "type": "candlestick",
  "symbol": "SOXL.US",
  "period": "1m",
  "isConfirmed": true,
  "streamEpoch": 42,
  "sequence": 9812,
  "revision": 1,
  "observedAt": "2026-12-03T14:31:02Z",
  "quality": "CONFIRMED",
  "candlestick": {
    "time": 1796308200,
    "timestamp": "2026-12-03T14:30:00Z",
    "session": "Intraday",
    "open": 45.0,
    "high": 45.2,
    "low": 44.9,
    "close": 45.1,
    "volume": 1200
  }
}
```

示例为合成数据。`observedAt` 表示 Hub 接收到或生成事件的实际时刻，不是市场时间；Collector 另外记录 received_at。gap 消息含 epoch、affected symbols 或全局范围、reason、last known event time；若无法确定精确丢失区间，标记保守的较大区间，禁止伪造精确缺口。health 建议增加 upstream connection/epoch、resubscribe pending/failed、push dropped、downstream overflow、calendar freshness、last event time。已有 historyUnsupportedUntil 为毫秒级时间戳（gateway.go:195–215）；K线 time 为秒，不可混用。

## 9. market-data-service v1.1 接入变更

| 模块 | 强制变更 |
|---|---|
| HubClient | M0 固定 commit；显式 period=1m, adjust=none, session=intraday；记录契约探测结果 |
| Collector | 默认关闭直到 P0 门禁；仅订阅 Hub 下游，不新建 Longbridge 连接；按实际行 session 校验 |
| Data quality | PROVISIONAL 内存；CONFIRMED 暂存；VERIFIED 仅来源于历史复核及覆盖校验；迟到低质量不覆盖历史已验证版本 |
| Reconcile | 启动、重连、epoch变化、drop/gap、收盘后触发；即使没有整根缺口也要对账断线区间 OHLCV |
| Coverage | 结合日历、停牌/无成交证据、quality 与 dirty 状态；当前时段不宣称已完整 |
| Scheduler | 每 SeriesKey 串行，逐缺口 checkpoint，历史任务 low；workers 初始1；遵循 301607 恢复时间 |
| Snapshot | 只发布 VERIFIED 且无未解决 dirty 的区间；按日期、schema、calendar、source、content hash 冻结 |
| Availability | 历史复核与真实实时可用时间分开记录；禁止回测借用后来的数据修订作为当时已知信息 |

临时兼容模式：没有 epoch/seq 的旧 Hub 可供历史-only backfill 和手动研究，但实时落库仅视为暂定；每次重连保守重叠回填最近若干交易日（初始3日，并扩大至实际未核验缺口）；每日收盘对账。若历史额度不可用，保留暂定数据、禁止正式快照，不能伪造 COMPLETE。

## 10. 测试覆盖与新增验收矩阵

现有源码中已看到：`TestCandlestickTimeUS_HK_CN`、`TestCandlestickAggregatorTradesAndQuoteDay`；`TestSubscriptionHubCandlestickRingOutOfOrderAndRollback`；`TestSameClientCandlestickSessionUpgradeUpdatesEntry`；`TestResubscribeWaitsForPriorUnsubscribe`；多项 canceled subscribe rollback 测试；`TestPriorityRateLimiterPriorityAndConcurrency`、`TestPriorityRateLimiterQueueOverflowAnd301606Backoff`。这些是已存在的测试，不等同于本次执行通过。其中 ring out-of-order 测试直接注入已合成 candle，不能证明底层成交乱序聚合正确；resubscribe order 测试针对 unsubscribe 后重新订阅的顺序，不等同于真实网络故障恢复和历史补齐验收。

| 测试ID | 场景 | 通过条件 |
|---|---|---|
| T01 | RTH 最后一根、提前收市、无后续成交 | 及时确认已存在 bar 或显式标记未确认；不造价 |
| T02 | 上游 push queue overflow | 丢包可见、dirty、补数触发 |
| T03 | 下游慢客户端/队列满 | 关键帧不静默丢失；断开或 gap；其他客户端不受拖累 |
| T04 | 上游断线3分钟、重订阅首次失败 | 明确 degraded，重试成功；缺口不标完整；历史修复后对账一致 |
| T05 | 下游断线并重新连接 | ACK/snapshot/delta 顺序可审计；补数幂等 |
| T06 | 乱序成交、重放、迟到修订 | OHLCV正确或标 dirty，未知身份不误去重 |
| T07 | 同 symbol/period 双客户 intraday/all | RTH 客户不会接收盘前盘后夜盘 |
| T08 | seed 与 delta 并发 | 不覆盖新值、不重复成交量；缺证据的重叠待复核 |
| T09 | 历史 offset 前/后翻页、1/2/1000 | 无静默跳页、游标递进、边界可证明 |
| T10 | 休市、短页、空页、权限错误、nil packet | 区分语义，禁止假完整 |
| T11 | DST、提前收市、运行超过30日 | 日历刷新有效，时间戳与业务日正确 |
| T12 | 20个并发历史客户端+实时推送 | 资源有界、控制面可恢复、实际 wire 限流合规 |
| T13 | leader cancel、高低优先级共享请求 | 活跃 waiter 不被误取消；优先级契约明确 |
| T14 | 301606 与 301607 | 退避/guard 期间不重试风暴，本地历史可用 |
| T15 | 复核后迟到的实时帧 | 已 VERIFIED 历史不被低质量值覆盖 |
| T16 | 数据库中断与快照冻结 | checkpoint原子、重启幂等、快照hash不变 |

建议先 `go test ./...`、`go test -race ./...`、`go vet ./...`；再执行可控 Mock upstream/WS 的故障注入，最后以显式授权真实联调（不在普通测试中依赖网络）。压测门槛在实际基线采集后冻结，不能将假设吞吐或延迟当作实测结果。

## 11. 实施任务与发布门禁

| 阶段 | 工作 | 粗估人日 | 门禁 |
|---|---|---:|---|
| R0 | 固定协议、真实分页/时段探测、复现测试 | 1–2 | T09/T10 结果明确 |
| R1 | 实时确认、乱序、会话隔离、seed barrier | 3–5 | T01/T06/T07/T08 |
| R2 | 上下游 overflow 可观测、epoch、重订阅、恢复信号 | 3–5 | T02–T05 |
| R3 | 日历刷新、历史接口语义、quality 元数据 | 2–3 | T09–T11 |
| R4 | wire 限流、Singleflight、压力与回归 | 2–4 | T12–T14 |
| R5 | MDS 联调、收盘复核与快照验收 | 2–3 | T15/T16，实际数据对账 |

以上为 13–22 人日初步估算（Hub整改及联调，部分与 v1.1 M0–M6 重叠，不应直接机械相加），非实测工时。先实现测试与最小修复，禁止大范围重构破坏现有引用计数和回滚。独立数据服务可以同时开发 M0/M1/M2 历史-only 路径；P0 未关闭前，不启用自动可靠 Collector，不将其输出用于正式量化快照。

## 12. Codex 执行指令

```text
先读取本报告并确认当前 longbridge-hub HEAD 与审查 commit 的差异。
在现有仓库创建独立修复分支；不改变公开接口默认行为。
逐项核实 H01–H15，先补复现测试再修改，已修复的项提供代码与测试证据。
优先 H01–H11，保留单上游连接与 symbol lane / rollback 约束。
禁止为修复历史完整性而内嵌 DuckDB、增加上游连接或绕过限流。
每项完成记录实际 test/vet/race 结果；真实行情探测需明确授权。
market-data-service 先按历史-only 运行，可靠 collector 门禁完成再启用。
```

**最终裁决：** 保留现有 Hub 架构；历史回源可在 M0 边界探测后有条件使用；WS 只能当作低延迟暂定数据源，直至故障可检测、补数可恢复、历史可复核。未完成真实 SDK 协议、账户权限、全量测试及压力测试验证，不宣称生产级长期数据可靠性。
