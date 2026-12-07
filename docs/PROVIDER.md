# Provider / Auth / Scheduler / Sync

官方 SDK v0.31.0 初始固定版本（live/go.mod），实际编译与真实账户验证待完成。禁止 TradeContext。OAuth、token refresh、取消/重新授权、权限 profile 与 API capability 检测；不得把已连接当作 realtime。区域/代理选择须合规、显式配置。

## 状态机
Disconnected -> Authenticating -> Connecting -> Restoring -> Running；异常 -> Degraded -> Backoff。连接 epoch 隔离旧回调。Owner 指定本地/远程/内嵌/离线模式，禁止跨设备自动夺取连接。单上游订阅；Desired/Actual 按 symbol+channel 引用计数，ACK 对账，容量使用 profile 与安全余量。歧义错误进入 reconcile_required，而非盲重试。当前 hub 只有基础引用计数和不确定状态隔离，尚无完整 supervisor。

## 优先级与额度
P0 恢复/实时关键、P1 用户交互、P2 分析、P3 预加载、P4 维护。独立 API 预算，token bucket、并发限制、singleflight、微批报价、指数退避+jitter、取消、aging。历史额度单独跟踪账户/自然月/标的，以上游 profile 与错误为准；额度耗尽不阻断实时。只预加载显式自选及活跃图表，并设置上限。

## 同步与聚合
权威历史查询分页，时间戳语义明确；检查重叠/缺口，补齐请求与实时订阅复用。实际逐笔成交按 session、tradeType、序列过滤和聚合；不得使用日累计量推造分钟柱。late trade/revision 与权威 K 线对账，发布新 commit。美股 extended/overnight 独立能力声明；未验证时返回 unsupported。完整日历、复权与同步是 P0，不由 demo 代替。
