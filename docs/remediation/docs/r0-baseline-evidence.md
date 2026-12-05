# R0 现状与复现证据

- 审查基线 / 当前 HEAD：`8901898748f66d278f2ef680bc9fc1d8748c13d7`（两者一致）
- 工作区差异：无已跟踪生产代码改动；仅新增未跟踪 `docs/` 与测试文件 `hub/remediation_r0_repro_test.go`
- Go：`go1.27.4 darwin/arm64`；模块 `github.com/One-Piecs/longbridge-hub/v2`
- 测试类型：全部 Mock / 内存 stub，无外网、无真实 Longbridge 调用、无授权账户
- 复现文件：`hub/remediation_r0_repro_test.go`（package hub，合成数据）

## 门禁命令与结果（本机）

| 命令 | 结果 | 说明 |
|---|---|---|
| `go vet ./...` | PASS（exit 0） | 含新测试文件 |
| `go test ./hub/ -run 'Test[^R]\|TestR[^0]'` | PASS | 既有套件不受新测试影响 |
| `go test -race ./hub/ -run 'Test[^R]\|TestR[^0]'` | PASS | 既有套件无数据竞争 |
| `go test ./hub/ -run 'TestR0_'` | FAIL（预期红灯，15 顶层 / 17 断言点） | 证明 H01–H15 可观测复现 |
| `go test -race ./hub/ -run 'TestR0_'` | FAIL 仅断言失败，无 race 报告 | 复现路径本身无数据竞争 |
| `CGO_ENABLED=0 GOOS={linux,windows,darwin} GOARCH=... go build ./...` | PASS ×5 | linux/amd64、linux/arm64、windows/amd64、darwin/amd64、darwin/arm64 |

红灯是 R0 的正确结果：每个用例在基线上因缺少相应能力而失败，整改实现后应转绿。未做任何生产修改使测试通过。

## H01–H15 逐项证据

| ID | 复现测试 | 基线源码位置 | 实测现象（实际结果） | 期望（整改后） | 状态 |
|---|---|---|---|---|---|
| H01 P0 | TestR0_H01_TailBarNotConfirmedWithoutNextTick | candlestick_agg.go:593-748（确认仅由 appendNewBar 的下一根触发） | 15:59 唯一成交后无 FinalizeDue 入口，尾根无后续 tick 永不确认 | 时钟驱动 finalize + grace，尾盘/提前收市及时确认且不造价 | FAIL 已复现 |
| H02 P0 | TestR0_H02_UpstreamPushOverflowSilentlyDropped | upstream_longbridge.go:1316-1326（select default 空操作） | pushCh 满后 8 个 packet 被静默丢弃，无计数/latch/gap | overflow 计数 + incident latch + dirty/gap，不阻塞 SDK 回调 | FAIL 已复现 |
| H03 P0 | TestR0_H03_SlowClientCriticalFrameSilentlyDropped | subscription_hub.go:1454-1462；server.go:612-628 | 缓冲超限 confirmed 帧既不送达也不断开（sendCalls=0, closed=false） | 可靠模式关键帧不静默丢，发 gap 或断连，慢客户不拖累他人 | FAIL 已复现 |
| H04 P0 | TestR0_H04_ReconnectHasNoEpochOrFailureState | upstream_longbridge.go:358-360,1259-1314（wsDo 错误被 `_=` 丢弃） | 重订阅全部失败仍无 epoch/状态/失败信号，外部无法区分 READY | epoch + 恢复状态机 + 有限重试 + desired generation 校验 | FAIL 已复现 |
| H05 P0 | TestR0_H05_OutOfOrderCloseAndReplayedVolume | candlestick_agg.go:608-692 | 乱序使 Close 由 101 倒退到 100；重放使 volume 10→20，无质量字段 | event-time OHLC、身份去重/迟到 dirty、行级 revision | FAIL 已复现 |
| H06 P0 | TestR0_H06_IntradayClientReceivesExtendedSession | subscription_hub.go:716-751,1324-1347（push 仅按 key 匹配） | intraday 客户收到 Pre 行 | requested/effective session 分离，snapshot 与 delta 按请求过滤 | FAIL 已复现 |
| H07 P0 | TestR0_H07_SnapshotRowsLackRowLevelFinality | types.go:209-227 | NormalizedCandlestick 无 Quality/Revision/ObservedAt/Epoch 字段 | 行级 final/observed/revision，未知不当最终，recent 失效可标 | FAIL 已复现 |
| H08 P0 | TestR0_H08_SeedSnapshotOverwritesLiveDelta | upstream_longbridge.go:1145-1192；subscription_hub.go:811-848 | seed 阻塞期间 delta(time=200) 被旧快照(time=100)覆盖丢失 | SUBSCRIBING→SEEDING→READY + staging/watermark barrier | FAIL 已复现 |
| H09 P0 | TestR0_H09_NilPacketTreatedAsSuccessfulEmptyPage | upstream_longbridge.go:591-593（resp==nil‖pkt==nil 返回 nil） | nil packet + nil error 返回 0 bars，伪装成功空页 | 区分 upstream-empty / decode / missing-packet / 权限，严格 metadata | FAIL 已复现 |
| H10 P0 | TestR0_H10_CursorHasNoTimezoneAndTruncatesSeconds | upstream_longbridge.go:1730-1743 | 秒被截断、无 cursorTimezone/边界契约，UTC 与交易所时区不可证 | 时区感知游标 + 真实探测边界 + contractVersion，未验证标 UNKNOWN | FAIL 已复现（格式确定，语义待真实探测 BLOCKED） |
| H11 P0 | TestR0_H11_CalendarNeverExpiresAndHasNoVersion | upstream_longbridge.go:1247-1257；candlestick_agg.go:795-800 | 日历仅判断 map 是否存在，无 coverage/version/expiry，过期不报 UNKNOWN | 异步周期刷新 + coverage/version/expiresAt + stale UNKNOWN | FAIL 已复现 |
| H12 P1 | TestR0_H12_LogicalTaskCountNotEqualToWireCount | gateway.go:118-137；upstream_longbridge.go:1145-1192 | 一次逻辑订阅实测展开为 4 个 wire 命令（static+calendar+seed+subscribe），限流只计 1 次逻辑任务 | 统一 wire 计费入口与命令组配额，无嵌套 semaphore 死锁 | FAIL 已复现（实测 wire=4） |
| H13 P1 | TestR0_H13_LeaderCancelPropagatesToActiveWaiter | coalescer.go:29-64（fn 直接用 leader ctx） | 健康 waiter 继承 leader 的 context.Canceled | 独立截止时间共享 ctx + waiter 引用计数 + 单 done channel | FAIL 已复现 |
| H14 P1 | TestR0_H14_ControlPlaneRejectedWhenQueueFull | rate_limiter.go:126-129,278-294 | 队列被 low 占满时控制面 high 任务被 429 HUB_QUEUE_FULL 拒绝 | 控制面预留 slot/queue + 历史并发上限 + 有界公平 | FAIL 已复现 |
| H15 P1 | TestR0_H15_UnknownSessionAndPlaceholderOHLC | upstream_longbridge.go:1584-1595；candlestick_agg.go:664-689 | 未知 proto session(999) 塌缩为 Intraday；volume-only 新 bar 用上根 close 伪造 OHLC=100 | 未知 session 隔离计数；占位价显式标记，不视为真实撮合 | FAIL 已复现 |

## 仍 BLOCKED / NOT RUN（不得标 PASS）

- 真实 Longbridge M0 分页/时段/边界探测（H09/H10 的语义部分、H11 夜盘业务日）：需显式授权、受控标的 SOXL.US、请求上限与脱敏记录；当前未授权，保持 BLOCKED。
- PROTOCOL reliable-v1 握手冻结：需 MDS V1.2 双方同意，未进行。
- J01–J24 故障注入、T01–T16 验收、G-H/G-S/G-L/G-R/G-O 双方联调：NOT RUN，依赖 R1–R5 实现与真实环境。
- 压力门槛数值：R0 仅采集旧 Hub 结构基线，未做压测，不报具体吞吐/延迟 PASS。

## 约束遵守

- 未修改任何生产代码；保留单上游连接、引用计数、symbol lane、取消回滚、纯 Go 构建。
- 未引入 DuckDB / CGO 生产依赖 / 新上游连接；未改动 sibling market-data-service。
- 未提交、未推送、未发布；未跟踪的用户 `docs/` 与工作区改动原样保留。
