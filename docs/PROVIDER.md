# Provider / Auth / Scheduler / Sync

官方 SDK v0.31.0 初始固定版本（live/go.mod），实际编译与真实账户验证待完成。禁止 TradeContext。OAuth、token refresh、取消/重新授权、权限 profile 与 API capability 检测；不得把已连接当作 realtime。区域/代理选择须合规、显式配置。

## 状态机
Disconnected -> Authenticating -> Connecting -> Restoring -> Running；异常 -> Degraded -> Backoff。连接 epoch 隔离旧回调。Owner 指定本地/远程/内嵌/离线模式，禁止跨设备自动夺取连接。单上游订阅；Desired/Actual 按 symbol+channel 引用计数，ACK 对账，容量使用 profile 与安全余量。歧义错误进入 reconcile_required，而非盲重试。当前 hub 只有基础引用计数和不确定状态隔离，尚无完整 supervisor。

## 优先级与额度
P0 恢复/实时关键、P1 用户交互、P2 分析、P3 预加载、P4 维护。独立 API 预算，token bucket、并发限制、singleflight、微批报价、指数退避+jitter、取消、aging。历史额度单独跟踪账户/自然月/标的，以上游 profile 与错误为准；额度耗尽不阻断实时。只预加载显式自选及活跃图表，并设置上限。

## 同步与聚合
权威历史查询分页，时间戳语义明确；检查重叠/缺口，补齐请求与实时订阅复用。实际逐笔成交按 session、tradeType、序列过滤和聚合；不得使用日累计量推造分钟柱。late trade/revision 与权威 K 线对账，发布新 commit。美股 extended/overnight 独立能力声明；未验证时返回 unsupported。完整日历、复权与同步是 P0，不由 demo 代替。

## History Sync Engine（初始实现）
`historysync.Engine` 每个 repository 一个实例；`Plan` 只读当前 Coverage，`Fill` 在有界单通道内重新计算缺口，然后请求 `Source.FetchPage`。每页必须返回同一 Dataset、缺口的连续前缀、严格递增且位于半开区间内的合法柱、明确覆盖状态与证据。页数/页大小/待处理请求均有配置上限，排队和回源可取消；队列满返回 ErrBusy，页预算耗尽返回 ErrPageBudget 和重新查询的缺口。每页通过 PutHistory 原子提交；后页失败不撤销先前成功页。只有 verified 范围能跳过；unknown/gap 在本次尝试中可推进但不会声明完成。并发等待者重新规划而非共享首个调用者的 context；已验证重叠区间不重复请求，未知范围允许重新验证。暂时全局串行，不承诺按标的并行、真正 singleflight 共享失败、优先级、公平性或 API 实际 RPC 限流。MaxPages 限制 source 调用数，不等同 SDK 内部请求数。真实 SDK offset 日期/分钟、方向、时区、分页边界及空结果证据须实测后适配；本轮没有 live 或 HTTP 接线，也未扩大行情权限。
