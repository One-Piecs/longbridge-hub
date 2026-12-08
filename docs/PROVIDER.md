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

## Longbridge by-date page source（保守适配）
依据官方历史 K 线接口 https://open.longbridge.com/docs/quote/pull/history-candlestick 和 SDK v0.31.0 的 HistoryCandlesticksByDate。日期请求包含首尾日期，超过 1000 条可能截断。DateSource 以交易所本地日历日切页（1d 最多 min(limit,28) 日；1m/5m/15m/30m/1h 一日），使用 America/New_York、Asia/Hong_Kong、Asia/Shanghai 时区和 AddDate 处理 DST。SDK 返回时间戳不改写，排序并校验全部原始行，再按请求半开区间裁剪。拒绝超过 limit 或达到 1000 条的可能截断响应、重复/越界/无效柱、未来请求、不匹配 source/scope/basis、不支持的时段或复权。分钟线建议 PageSize=1000；较小值可能拒绝整日响应而非静默截断。首版仅常规时段、不复权；周/月、前复权、夜盘待验证。所有页（含空页）均 unknown，不能推断完整性；本轮不标记收盘确认。historyPageSource 复用已有 QuoteContext，不新增连接。SDK 可能内部补页，因此一个 source 调用不是确定的一次底层 RPC。尚未接入默认 live server、SQLite 实时回源或 HTTP 路由。真实 smoke 需用户主动停止同账号其他 owner，设置 LB_HUB_LIVE=1、LB_HUB_HISTORY_SMOKE=1、LB_CLIENT_ID，执行 (cd live && go test -count=1 -v -run '^TestLiveHistoryDatePage$' .)，最多涉及 3 个标的的月度历史额度（若本月未查询），不落地行情、不打印价格。

## Calendar evidence diagnostics
`Calendar.RegularDayAt` generates local-day absolute regular-session windows from the selected snapshot. Half-day close unknown, wrong zone, unknown or overlapping layout, overnight regular session, outside coverage remain unknown. `historysync.AssessCalendar` compares one elapsed full local date of unadjusted regular 1m/1d observations; 1m compares exact minute-open timestamp sets and reports missing/unexpected labels; 1d compares local date count only. The report records dataset identity, calendar version, date, reason and match/mismatch/unknown, and never modifies bars, confirmation or Coverage. A grid match is not proof of completeness. A difference is not necessarily a data gap: no-trade, halts, auction and label conventions require independent validation. The updated TestLiveHistoryDatePage logs these diagnostics using committed 2026 calendar fixtures; same 6 fetches as before, no additional queries or price logging. The first 12 mismatching local labels are shown per list. Do not promote coverage or suppress future fetches until the provider timestamp and auction semantics, entitlement, version binding, and atomic storage/invalidation contract are validated.
