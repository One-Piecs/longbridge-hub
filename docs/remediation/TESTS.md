# 回归测试实施规范

所有测试尚未实现/执行，已有测试名称来自审查报告而非本次运行。先记录当前 HEAD 的 baseline，避免把原缺陷、环境失败与新回归混淆。

## 现有测试必须保留
| 现有测试 | 保护范围 |
|---|---|
| TestCandlestickTimeUS_HK_CN / TestCandlestickAggregatorTradesAndQuoteDay | 市场时段及价量合成 |
| TestSubscriptionHubCandlestickRingOutOfOrderAndRollback | 已合成 bar 的 ring / 回滚（不代表成交乱序正确） |
| TestSameClientCandlestickSessionUpgradeUpdatesEntry | session 升级 |
| TestResubscribeWaitsForPriorUnsubscribe | 退订再订阅顺序（不代表真实断网恢复） |
| TestCanceledStartedSubscribeKeepsSymbolOrder / TestCanceledStartedSubscribeSuccessRollsBackBeforeNext | 取消后 wire 顺序及回滚 |
| TestCanceledStartedCandlestickSuccessAndUpgradeRollback | 合成订阅升级回滚 |
| TestRollbackDoesNotHangWhenUpstreamUnsubscribeFails / TestRollbackRetryableQueueFullBounded | 有界回滚 |
| TestRemoveClientWhileWaitingForSymbolLaneDoesNotLeakSubscription | 引用计数与 lane |
| TestPriorityRateLimiterPriorityAndConcurrency / TestPriorityRateLimiterQueueOverflowAnd301606Backoff / TestPriorityRateLimiterRecoversTaskPanic | 队列、并发、退避、panic |

## T01–T16 原审查验收矩阵
| ID | 拟实现测试与通过条件 | 类型 |
|---|---|---|
| T01 | fake clock 推到收盘+grace；尾根确认恰一次，无后续 tick，无虚构 OHLC；提前收市 | 单元 |
| T02 | pause worker + tiny pushCh；丢新包计数，latch 可见，gap/断开，完整行数但错误 OHLCV 可被对账 | Mock+联调 |
| T03 | 停止读取某客户端，填满 bytes/queue；关键帧不静默丢弃、健康客户端持续收帧 | Mock WS |
| T04 | 上游断开3分钟，首轮订阅失败，再成功；epoch隔离、desired generation、历史修复前不完整 | Mock+真实受控 |
| T05 | 下游重连，ACK/snapshot/delta 顺序与序列；MDS 持久锚点重叠补数幂等 | 双方 |
| T06 | 乱序、同价同量合法成交、明确重放 ID、未知身份、迟到修订；OHLCV 正确或 gap | 单元/fixture |
| T07 | A intraday/B all，两种顺序、取消、重连；A 绝无非 RTH 行 | 单元/WS |
| T08 | seed 阻塞时注入 delta；snapshot 不回退 revision、不双计成交；切点未知标污染 | 单元/WS |
| T09 | count1/2/1000 前后分页，日期对照，DST 跨日；实际边界、时区及严格推进证据 | Mock+真实 |
| T10 | 短/空页、nil packet、休市、权限错误；不能伪 COMPLETE | Mock+真实语义 |
| T11 | 超过30日、DST、提前收市、午休、夜盘未确认；过期 UNKNOWN | 单元+真实 |
| T12 | 20个并发历史客户端+实时事件，统计实际 wire 命令组、延迟、等待、资源峰值 | Mock压力 |
| T13 | leader cancel、waiter 仍活跃、最后 waiter 取消、高优先级提升，无 goroutine 泄漏 | 单元/race |
| T14 | 301606/301607、队列满、重启；无重试风暴/额度绕行，clean cache 仍可用 | Mock+MDS |
| T15 | MDS VERIFIED 后迟到实时帧；不得覆盖已验证数据 | 双方 |
| T16 | MDS DB事务中断、快照冻结、旧修复不能清新污染，hash 不变 | 双方 |

## 测试实现与命令
用现有 Go package 的 fake/stub upstream，注入 Clock、wire transport、calendar provider、queue capacity、barrier hooks。并发测试使用 channel barrier 而不是不确定 sleep；fake clock 测截止、退避。所有 fixture 使用合成数据，关键断言包括 actual wire count、无重复订阅、refCount>=0、无锁死、旧连接事件无效。运行：
```sh
go test ./...
go test -race ./...
go vet ./...
CGO_ENABLED=0 go build ./...
# 重点并发测试实现后重复执行，名称按实际实现替换
# go test -race ./hub -run 'TestReliable|TestReconnect|TestSingleflight' -count=20
```
依据仓库原 CI/Makefile 验证目标 OS/arch（不能用本机编译替代跨平台发布验收）。普通测试不访问网络；race 本机需 CGO 编译支持，生产保持纯 Go。真实探测单独 opt-in，指定受控标的 SOXL.US、结束交易日、请求上限和脱敏记录；不在真实服务主动制造溢出或耗尽额度。真实网络故障通过授权测试环境/代理模拟，不影响正在使用的主 Hub。

## 压力测试门槛
R0 采集旧 Hub 基线，R4 前双方冻结资源预算、p95/p99 推送延迟、恢复时限、历史等待/延期上限、请求数与内存峰值目标。必需硬约束：单上游连接、零静默关键帧丢失、有界内存/队列、实际 wire 不超过已知配额、无死锁/竞态。未测不得报具体性能 PASS。测试结果写 `docs/evidence-template.md` 的格式。
