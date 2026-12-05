# 整改技术设计

## 1. 架构与职责
```mermaid
flowchart TD
  LB[Longbridge 单一 quote WS] --> RX[有界 ingress / overflow detector]
  RX --> AGG[Session-aware candle aggregator]
  CAL[版本化交易日历] --> AGG
  AGG --> PUB[每连接过滤 / barrier / 序列]
  PUB --> LEG[Legacy best effort]
  PUB --> REL[Reliable v1 / gap or disconnect]
  MDS[market-data-service] --> HIST[历史 HTTP / metadata]
  HIST --> WIRE[wire limiter / priority / quota guard]
  WIRE --> LB
  REC[连接恢复协调器] --> WIRE
  REC --> PUB
  REL --> MDS
  MDS --> DB[DuckDB / DIRTY / reconciliation / Parquet]
```
Hub 仍是内存网关；MDS 是持久化及对账唯一责任方。Hub 不需要回放日志或保证精确重放。修复目标是有限资源内检测中断、保留因果与时段证据、可靠客户端明确失败，随后由 MDS 修复。普通客户端保持原协议。

## 2. H01/H05/H15：K线合成
- 引入可注入 Clock、CalendarProvider、SessionResolver。BarKey = symbol + period + actualSession + openTime；内部 series 共享 superset，最终向每客户端过滤。市场业务日期由日历解析；跨午夜夜盘按真实规则，HK/CN 午休不跨桶。未通过夜盘契约就不声明可靠夜盘。桶按 session open 对齐；短尾桶由明确日历定义 closeAt。
- 每次输入按已验证成交分类决定 price/volume/turnover 更新。优先使用交易所事件时间和稳定上游成交 ID/序号（如确实提供），不能用 price+volume+timestamp 模糊去重合法成交。无稳定身份且遇重放歧义 → gap；禁止无条件叠加不确定 volume。报价累计量与逐笔成交量不得双计，规则以 SDK/真实样本为准，未核验数据只作暂定。
- Open/Close 取最早/最晚有效价格事件；相同 timestamp 的先后依据经验证的序号，否则标记不确定。High/Low 是有效成交价极值；volume-only 更新不生成虚构 OHLC，也不能用上根收盘价伪造开盘。旧尾部保留有限迟到窗口，窗口外变化发 gap 触发历史对账，不静默忽略。
- 定时器 `FinalizeDue(now)` 遍历已存在的 bar，`now >= closeAt + grace` 且日历有效时触发一次 confirmed；下一桶不再是唯一触发条件。提前收市/尾盘/稀疏成交无后续 tick 同样适用。日历过期、缺口或 OHLC 不完整则明确 dirty/gap，不能假确认。迟到可修订旧 confirmed，revision 增加，observedAt 为实际发布时间，保留 confirmed 语义而非再次创建新 bar。
- 聚合器锁内只变更内存/收集事件；锁外分发。跨时段有序插入按 UTC + actualSession 稳定排序，ring trim 更新所有索引；不要按 tail.index+1 假定全局排序。内存按每 series 和迟到窗口设限。

```go
// 建议接口，按现有源码实际类型适配，不是已编译实现。
type CalendarProvider interface {
    Resolve(symbol string, at time.Time) (SessionWindow, error)
    Refresh(ctx context.Context, market MarketCode) error
}
type CandleEngine interface {
    ApplyTrade(ev TradeEvent) []CandleEvent
    ApplyQuote(ev QuoteEvent) []CandleEvent
    FinalizeDue(now time.Time) []CandleEvent
    Invalidate(scope GapScope) []ControlEvent
}
```

## 3. H06/H07/H08：订阅、快照 barrier
保留 upstream refcount 与 symbol lane。客户端记录 requestedSession，entry 记录 effectiveSession；all 升级只改变共享订阅，ACK 两者均返回，snapshot/delta 按 requestedSession 过滤。近期 HTTP stream cache 只在口径、freshness、epoch 可用时使用；未知状态显式标注，历史复核只能走 history。

Bootstrap：先登记 subscriber/代数、打开有界 staging，再发 seed 请求；seed 含未知最终性的行只能预热。按稳定 bar identity 合并 seed 与 pending delta；不以到达先后覆盖已知较新状态。若 seed 与成交增量有重叠但无法证明累计成交切点，不尝试盲目加量，发 gap；MDS 历史复核。对每连接使用单一 publication serializer：冻结快照与待发送增量 → ACK → snapshot（watermark 为快照包含的连接序号切点）→ replay 尚未包含的增量。切点不明/缓冲溢出即失败/断开。禁止网络 I/O 持有全局 h.mu。兼容旧 ACK 与 snapshot 字段；reliable 精确契约见 PROTOCOL。

## 4. H02/H03/H04：丢包与恢复
```mermaid
stateDiagram-v2
 [*] --> CONNECTED
 CONNECTED --> DEGRADED: overflow / disconnect / invalid data
 DEGRADED --> RECONNECTING
 RECONNECTING --> RESUBSCRIBING
 RESUBSCRIBING --> RECOVERING: all desired subscriptions acknowledged
 RESUBSCRIBING --> DEGRADED: error or generation changed
 RECOVERING --> READY: transport barrier valid
 READY --> DEGRADED: new incident
```
- Ingress 保持有界且非阻塞 SDK 回调；overflow 直接计数、设置独立原子 incident latch，不能依赖已经满的 queue 发送 gap。单独控制路径消费 latch；无法知道标的/起点时全受影响 series 保守失效。收到旧 epoch packet 丢弃并记录；不让旧连接污染新状态。
- 每个可靠客户端一条发送队列；provisional 更新仅在序列分配前合并。关键帧 ACK/snapshot/confirmed/revision/control 不静默丢弃；超过字节或消息上限则尽力发送 gap，否则强制断开；不得等待慢客户端。Legacy 也记录 drop metrics，默认不改变旧客户端行为。读取/pong 与有界订阅命令 worker 分离，连接 context 取消触发既有回滚；同客户端命令顺序保留。
- 恢复协调器以 desired generation 对照 actual wire state，按 symbol lane 串行，检查每个 resubscribe 返回值，有限超时/退避，失败保持 DEGRADED，不因 SDK callback 直接 READY。恢复时重验当前 desired（取消的不能复活）；新世代隔离 stale cache/aggregator tail，受影响区间发布 gap。上游 epoch 改变时关闭旧 reliable 连接（尽力发 gap），新连接重新握手、订阅、barrier；旧进程不复用 epoch/connectionId。Legacy 按原方式恢复且不声称完整。
- READY 仅表示传输恢复；不清除 MDS DIRTY。没有可靠上游 sequence 时无法探测供应商内部静默丢包，故即使 reliable 也须历史复核。

## 5. H09/H10/H11：历史与日历
- 保留 `/v1/kline/history` date/offset、原响应数组；新增 opt-in metadata/严格参数模式。日期起止完整、start<=end、mode 合法；offset count 1–1000、方向和 datetime 校验。旧允许的省略参数不突然变更默认，严格模式拒绝歧义。nil packet（期望响应时）与 decode/权限错误不得伪装空页。空页可为休市/权限/范围边界，返回可验证的错误或 UNKNOWN，不判 COMPLETE。
- 不自行推定 datetime 的时区/边界。M0/R0 以真实已结束 RTH 做 count1/2/1000 前后页、日查询对照，覆盖 DST、周末、提前收市；在证据确定后记录 cursorTimezone、boundary、contractVersion。未验证时 UNKNOWN，MDS 不启用 G-H。日期截断、重复、错序、停滞由 MDS 计算集合差并持久 checkpoint；Hub 只负责单页，不引入长期分页状态。
- 日历按市场/board 保存 coverageFrom/To、version、fetchedAt、expiresAt，异步定期刷新，失败退避；过期/超出覆盖范围视 UNKNOWN。不在 push worker 同步调用网络。按真实 session 表计算交易日、节假日、提前收市；unknown proto session 不默认 Intraday（Legacy 可保留既有字段兼容，但可靠元数据标 unknown 并隔离）。

## 6. H12/H13/H14：限流与并发
- 区分逻辑请求队列与实际 wire 请求：所有需要配额的 wsDo（包括订阅、seed、static、calendar、重订阅、回滚）在单一 wire 调度入口计费一次；实际命令组的账户额度以探测/官方契约为准，不能直接把旧 6 req/s 设为历史额度。健康/控制面预留有界容量，不突破全局上游限制；历史 worker 默认1。
- 不允许外层持有 wire 并发槽再请求内层槽。symbol lane 负责顺序；wire 调度负责网络限流；锁顺序写进测试。取消已发出请求按原 ambiguous wire rollback 语义，保留 grace/refcount/generation。
- singleflight key 包含 symbol/period/adjust/session/全部查询条件；共享 context 自有 deadline、waiter 引用计数、一个 done channel；leader 取消不影响仍活跃 waiter，最后 waiter 退出才取消任务；高优先级 waiter 在 queued 阶段提升 shared job，不重复发送已经运行的任务。无 waiter 泄漏。
- 使用控制面保留 slot/queue + 历史并发上限 + aging/加权公平，若上游退避禁止对应命令则不绕过；低优先级可显式延期并记录等待时间。保留 301606 退避、301607 guard（原6小时保护值非官方重置承诺），禁止额度绕行。重启后的 guard 恢复策略需联调（不伪造恢复时间）。

## 7. 监控、发布及兼容
建议健康扩展：hubCommit/buildId、protocol capabilities、connection state/epoch、resubscribe pending/failed、ingress drop（按类型）、downstream overflow、calendar age/range、wire count/command group、queue length、last observed time、historyUnsupportedUntil（毫秒）。旧 health 字段不删；缓存 Meta 不能掩盖连接降级。日志脱敏，指标 label 避免无限 connectionId 基数。
发布默认 reliable 关闭，历史增强 opt-in；先测试纯 Go 构建、旧客户端 golden JSON、MDS Mock，再有授权真实探测。升级失败可回退旧 Hub 二进制；必须先停 Reliable Collector、标记未复核区间，MDS 可继续读取 clean cache，不能自动宣称可靠。
