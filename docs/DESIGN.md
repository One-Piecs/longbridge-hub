# V3 设计基线

## 分层

官方 SDK（单 QuoteContext） -> Provider -> Connection Supervisor -> Subscription Registry -> Normalizer -> Event Store -> HTTP/WS/Go API。

历史拉取 -> Scheduler（按权限/预算/优先级） -> History Repository -> Calendar/Session Engine -> Bar Reconciler -> Revision events。

MVP 目前实现 Provider、Subscription Registry 的初始版本以及 HTTP/SSE，不代表上述生产模块全部完成。

## 生产设计

- 所有行情均带 instrument/venue、source、session、adjustment、event_at、received_at、epoch、source sequence、quality、revision。价格使用十进制字符串；严禁用 0 替代未知价格。
- K 线键由 symbol + source + period + session policy + adjustment + open_at 构成。未经交易日历确认的 close_at 和 confirmed 必须为空。数据纠正是有版本的事件，不覆盖已冻结的分析快照。
- 订阅管理使用 desired 与 actual 集合、连接 epoch 和订阅 ACK。断线将状态标记为 stale；新连接先恢复 desired，再补齐历史与当前快照。歧义 RPC 错误先对账而非盲目重试。当前 MVP 需重启恢复不确定状态。
- 交易日历必须版本化并支持 DST、节假日、半日市、午休及美股各交易场所扩展时段。不可用时停止确认 K 线。不要根据 quote 的日累计成交量直接拼凑分钟 OHLCV；优先权威历史或经过验证的逐笔合成，重连后与权威柱对账。
- 限流依据上游返回权限和当前官方文档，分历史、交互和订阅预算；相同请求去重，批量报价合并；禁止固定不经核验的限流值作为官方保证。
- 多消费者：WebSocket 协议提供 subscribe/unsubscribe/ack/snapshot/event/error，含连接 epoch、序列、明确 gap/resync 消息。慢客户端隔离；报价快照允许可解释合并，成交与已确认 K 线修订不可静默丢弃。
- OpenBar 的内嵌模式调用 Go 核心，不通过本地 HTTP 自我调用；独立模式走相同消息语义的网络适配器。V2 兼容层单独开发，原生 Chan/Wave/Pine 只消费有权限、口径明确且已确认的数据。
- 本地 token 与 OAuth 凭证分别管理；默认 loopback，远程需要 TLS 或受信任网络及严格鉴权。生产实现不得初始化 TradeContext。

## 验收门槛（尚未全部通过）

1. SDK 编译、OAuth 首次与刷新、真实美股/港股/A 股报价及权限验证。
2. 同账号单连接、480 标的压力测试、重连/ACK 不确定/速率限制故障注入。
3. 多交易时段 K 线、午休、夏令时、半日市、数据缺口、权威柱修订与复权测试。
4. WS 协议契约、多客户端/慢客户端/断线补齐，历史请求调度及缓存隔离。
5. Go 内嵌 API 与外置 API 的语义一致性；OpenBar Feed/Chan/Wave/Pine 因果回归。
6. Linux/macOS/Windows 构建及真实运行；性能、内存预算和凭据泄露测试。

## 参考（官方）
- https://github.com/longbridge/openapi-go/tree/v0.31.0
- https://open.longbridge.com/docs
- https://open.longbridge.com/docs/quote/subscribe/overview
- https://open.longbridge.com/docs/quote/pull/candlestick
