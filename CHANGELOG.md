# Changelog

## [v2.3.8] - 2026-12-17

### Fixed

- **K 线订阅初始化恢复**：当供应商历史大页因无效 K 线被拒绝时，依次尝试较小的已校验页面作为订阅快照，避免 3m、5m 等周期持续重连；仍拒绝无效数据，其他错误直接返回。该修复不改变历史分页接口，也不保证异常历史区间可用。

## [v2.3.4] - 2026-12-08

### Fixed

- **reliable-v1 序号不再跳跃**：此前 wrapper 先分配 connection-scoped `sequence` 再把帧交给底层队列，而队列有两种行为会在编号之后破坏顺序：同一标的的 provisional 帧会被**合并替换**（被替换那帧的号码直接从线上消失，例如 3 跳到 5），control 帧会被**优先发送**（gap / error 可能抢在序号更小的 K 线之前）。现在所有已编号帧统一以 `outboundReliable` 进入同一条 FIFO 且禁止合并，编号与入队在同一把锁内完成，因此线上顺序恒等于序号顺序；keepalive（ping/pong）仍不占号；入队失败会以 1011 关闭连接，而不是让空洞发给客户端。legacy 客户端不受影响（wrapper 只在 `protocol=reliable-v1` 时存在），provisional 合并对 legacy 保持原样。
- 未放宽客户端校验：没有任何序号容错被加入服务端或客户端契约。

## [v2.3.3] - 2026-12-07

### Fixed

- **同一秒多笔成交不再冻结当前分钟柱**：此前一旦出现“同一秒两个不同价格”，该分钟柱会被标记歧义并**跳过该秒之后的成交**；报价流仍更新，所以自选列表在动而 K 线看起来像每分钟才更新一次。现在歧义只表示“该秒内的价格顺序未知”，该分钟后续成交照常并入：成交量、最高/最低、以及来自更晚一秒的收盘价都会继续更新，行仍带 `ambiguous` 标记。重放保护不变——完全相同指纹的成交仍被拒绝，不会重复累加。
- **种子快照的当前分钟柱不再卡住**：bootstrap 的种子行有价格但没有事件时间，此前每个实时成交都直接返回“歧义”且不与种子合并，导致该分钟柱停在种子值上直到下一分钟。现在实时模式下该成交会接续这一根柱（行标记歧义，因为种子与实时的成交量切点不可证），后续成交正常排序；确认模式（confirmed push）仍为 fail closed，不叠加不可证的成交量。

## [v2.3.2] - 2026-12-07

### Added

- **epoch 变化后自动重建蜡烛序列**：上游重连会失效合成尾部并清空 live 缓存；此前已有订阅会一直保持 dirty、不再产出 bar，直到客户端自行退订重订。现在每次世代切换会为现有蜡烛订阅重新拉取 seed 重建序列（复用正常订阅路径，seed 与 staging 冲突时仍 fail closed 为 uncertain），并向 legacy 订阅者补发快照；可靠连接本就随该世代关闭，不重复补发。重建全程有 10s 预算、单次串行，`Close` 会等待其结束。
- `health.candleInvalidations` 记录 dirty 序列的原因（`epoch`、`calendar-unknown`、`close-unknown`、具体日历原因等），此前只能看到计数。

### Fixed

- 单根不可验证的 bar 不再停掉整条序列；行级歧义不再被当作整条序列失效。

## [v2.3.1] - 2026-12-07

### Added

- **`upstream_reconnected` 帧**：上游重连时可靠连接先收到 `{"type":"upstream_reconnected","recoveryState":...,"epoch":N}`，随后才是 epoch `gap` 与关闭；`subscription_recovered` 增加 `epoch`，采集端可把恢复绑定到对应世代。
- 可靠控制面帧（`capabilities`/`upstream_reconnected`/`subscription_recovered`）纳入控制队列，不再与行情帧混排队列，保证它们相对 gap 的顺序。

## [v2.3.0] - 2026-12-07

首个包含 R0–R4 整改与 23/5 夜盘支持的版本。Legacy 线协议保持逐字段不变；新能力默认关闭或按需求显式开启。

### Added

- **美股 23/5 夜盘合成（`LB_HUB_OVERNIGHT_MODE=synthesize`）**：夜盘 `21:00–04:00 ET`（生效日 2026-12-06，之前为 `20:00–04:00`）可参与合成，业务日按「≥20:00 归下一自然日」解析；`session=all` 订阅者才会收到夜盘行。默认仍为 `quarantine`（只计数、不合成）。
- **Reliable v1（opt-in，`?protocol=reliable-v1`）**：能力帧为首帧且占 `sequence="1"`；每连接 `connectionId`、不透明 `streamEpoch`、连接级连续序号；快照携带 `watermark`（= 该帧自身序号）与行级 `isConfirmed/revision/observedAt/quality/finalKnown`；`READY` 时广播 `subscription_recovered`；上游 epoch 变化先发可靠 gap 再 1011 关闭。契约见 `docs/remediation/docs/reliable-v1-contract-for-mds.md`。
- **历史接口**：单页 `metadata`（含 `atCap`、`truncated`、`firstTime/lastTime`、`constraints`）、游标契约回显；`LB_HUB_HISTORY_CURSOR_CONTRACT=probed-2026-12-05` 可声明已实测的游标语义（`market-local` + `inclusive`）并放行 `contract=strict-v1`，默认仍为 `unverified`。
- **额度与并发**：wire 计费下沉到 `wsDo` 单一入口，wire/history/control 三桶隔离；历史并发默认 1（`LB_HUB_HISTORY_CONCURRENCY`）；控制面保留名额；调度等待时间度量（`highWaitMs*`/`lowWaitMs*`）。
- **健康检查**：新增 `usSessionSchedule`、`us235Cutover`、`overnightMode`、`candleInvalidations`、`calendars`、`calendarSkipBreakdown`（含 `overnight`）、`ingressDrops`、`downstreamDrops`、`historyGuard`、`historyContract`、`dirtyCandleSeriesCount` 等。

### Changed（行为变更，请阅读）

- **行级歧义不再触发对账**：同一秒内不同价格无法定序时，该行仍标 `ambiguous`，但不再把整条序列标记为不可信、也不再向客户端发 `CANDLE_AMBIGUOUS`；只有**带 `gap`** 的失效事件才要求重新同步。
- **单根 bar 的歧义不再停止序列**：无法去重的重复成交只作废那一根 bar（永不确认），序列继续合成。此前一个重复成交就会永久停掉该 series。
- **会话标签按时间校正**：供应商把全球时段成交标成常规/未知会话时，按时间归为 `Overnight`（覆盖窗口外仍丢弃）。
- **301600 映射**：`too many query days` 从 `404 SYMBOL_NOT_FOUND` 改为 `400 UPSTREAM_INVALID_REQUEST`（保留 `upstreamCode`）。
- **半日市算作交易日**：供应商只把半日市放在 `halfTradingDays`，此前会被判为非交易日并停止合成。

### Fixed

- 溢出丢包不再让全 hub 永久停合成：控制路径按可证明的标的逐个失效，不可证明时才全网保守失效；丢弃按类型计数。
- 重连恢复期间取消的订阅不再被重订阅复活（补偿 unsubscribe，`resubscribeReverted` 可见）。
- live 缓存按 `revision`/最终性合并，迟到行不再覆盖更新的行。
- 失效事件带上有界 gap（`from`/`to`/`reason`），可靠客户端按协议形状接收。
- 客户端命令队列按条数与字节双限；控制帧独立队列；临时帧在发送队列内合并。

### Known limitations

- 真实 **RTH 全天**与供应商 **301607 阈值**未验证；夜盘覆盖未与 market-data-service 冻结。
- 无 CHANGELOG/发布签名历史：`dist/` 只提供 SHA256 校验和，无 GPG/codesign。
- `historyGuard` 为进程内状态，重启后语义 `UNKNOWN`（不伪造恢复时间）。

## [v2.2.1] - 2026-12-04

- 上游订阅失败/超时回滚订阅（含引用计数与 lane 顺序）。

## [v2.2.0] - 2026-11-27

- 模块路径改为 `/v2`。

## [v2.1.1] - 2026-11-19

- 导出 `hub` 包、MIT LICENSE、内嵌 OAuth 辅助。

## [v2.1.0] - 2026-11-05

- `LB_HUB_REGION=cn`（中国大陆接入点）支持；SOCKS5 代理归一化（`socks5h` → `socks5`）。
