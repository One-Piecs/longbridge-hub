# R0–R5 整改任务（R0 复现已建立并在基线红灯；R1–R5 NOT RUN）

审查基线固定；每项记录 HEAD 差异、复现、实现、测试、真实验证状态。阶段依赖：R0→R1/R2/R3（R1 依赖 R3 日历抽象）；R4 在生产压力验收前；R5 双方联调。历史 G-H 可独立验收，不等待 R2/R4 全部完成。P0=可靠采集接入门禁，P1=工程/压力验收必修，不等于旧功能不可用。

| 阶段 | 任务 | 产出 | 原报告估算 |
|---|---|---|---|
| R0 | HEAD 对比、真实协议探测、Mock、复现测试 | contract/evidence、现状报告 | 1–2人日 |
| R1 | H01,H05,H06,H07,H08,H15 中合成部分 | fake clock、session filter、barrier | 3–5 |
| R2 | H02,H03,H04 | gap、序列、重连状态机 | 3–5 |
| R3 | H09,H10,H11 | history metadata、calendar cache | 2–3 |
| R4 | H12,H13,H14,H15 剩余 | wire limiter、公平性、回归 | 2–4 |
| R5 | MDS V1.2 联调 | G-H/G-S/G-L/G-R/G-O 证据 | 2–3 |

合计13–22人日，原报告粗估，未经新工作量核算。

## H01–H15 逐项执行

每项以下复现测试必须先失败（若已经修复，提供通过与源码证据）。相关行号指原审查 commit，当前 HEAD 重新定位。

| ID / 等级 | 代码入口 | 修改任务 / 完成条件 | 测试 |
|---|---|---|---|
| H01 P0 | candlestick_agg.go:593–747 | 定时 finalize、grace、session close；尾根无后续成交也确认；不造 bar | T01/J01,J02 |
| H02 P0 | upstream_longbridge.go:1316–1336 | overflow 计数、独立 latch、gap；移出 worker 日历 I/O | T02/J03,J04 |
| H03 P0 | subscription_hub.go:1454–1462; server.go:612–627 | per-client queue、控制帧不静默丢；慢客户断开 | T03/J05,J06 |
| H04 P0 | upstream_longbridge.go:358–360,1259–1314 | 恢复状态、epoch、失败重试、desired generation、缓存失效 | T04,T05/J07,J08,J09 |
| H05 P0 | candlestick_agg.go:608–692 | event-time OHLC、身份去重、迟到 revision/gap | T06/J10,J11 |
| H06 P0 | subscription_hub.go:694–751,823–848,1324–1346 | requested/effective session 分离，所有输出过滤 | T07/J12 |
| H07 P0 | types.go:209–227; gateway.go:306–339 | 行级 final/observed/revision，未知不当最终，recent 失效 | T08/J13 |
| H08 P0 | subscription_hub.go:811–849; upstream_longbridge.go:1155–1191 | staging、watermark、seed/delta 切点，有界失败 | T08/J13,J14 |
| H09 P0 | server.go:285–379; upstream_longbridge.go:763–819,564–597 | 严格模式参数/错误/单页 metadata，nil packet 非空成功 | T09,T10/J15,J16 |
| H10 P0 | symbols.go:292–310; upstream_longbridge.go:1730–1743 | cursor 时区、包含边界真实探测与版本记录；未知拒绝严格声明 | T09/J15 |
| H11 P0 | upstream_longbridge.go:1247–1257; candlestick_agg.go:785–800 | 异步刷新、覆盖/版本、日历过期 UNKNOWN | T11/J17,J18 |
| H12 P1 | gateway.go:118–137; upstream_longbridge.go:1145–1191,1305–1313 | 每 wire 计费、全局额度、无嵌套死锁 | T12,T14/J19,J20 |
| H13 P1 | coalescer.go:29–63; gateway.go:365–379 | 独立 context、取消、优先级提升、共享 done | T13/J21 |
| H14 P1 | rate_limiter.go:121–144,208–218,278–345 | 控制面保留、有界公平、队列与退避 | T12,T14/J19,J20 |
| H15 P1 | candlestick_agg.go; upstream_longbridge.go:1584–1594 | 成交分类、占位价、跨时段排序、unknown 隔离 | T06,T07,T11/J10,J12,J18 |

## 阶段关闭清单
- [~] R0（Mock/静态部分完成，真实协议探测 BLOCKED 待授权）：已记录实际 HEAD=89018987、工作区差异、Go/构建矩阵、既有测试基线；H01–H15 复现测试已落地 `hub/remediation_r0_repro_test.go` 并在基线全部红灯（15 顶层 / 17 断言点），证据见 `docs/remediation/docs/r0-baseline-evidence.md`。真实分页/时段 M0 探测、PROTOCOL 握手冻结仍 BLOCKED，需显式授权与 MDS 同意，未执行不标 PASS。
- [~] R1（本地 Mock 断言完成，真实验收 BLOCKED）：H01 定时 finalize/grace/半日/无成交不造 bar（T01）；H05 event-time、迟到修订（已确认行与更早 bar）、窗口外 gap、指纹容量失败关闭（T06 部分），稳定成交身份 BLOCKED；H06 requested/effective 分离、两种订阅顺序、取消升级、重连过滤（T07）；H07 行级 final/observed/quality（T08/J13）；H08 有界 staging、冲突 fail closed、不双计成交、live 缓存按 revision/finality 合并（T08 部分），序号 watermark BLOCKED；H15 占位价、跨时段排序、未知时段隔离、无价桶歧义发布（T06/T07/T11 部分）。
- [~] R2（本地 Mock 断言完成，真实验收 BLOCKED）：H02 溢出计数、独立 latch、按标的收窄失效、按类型丢弃统计、有界 gap（T02 部分）；H03 每连接命令队列（条数+字节）、控制帧独立路径、发送队列级合并、按类别丢帧指标、慢客户端隔离（T03）；H04 epoch、恢复状态机、有界重试、ingress 世代隔离、跨 epoch 缓存失效、取消订阅不被重订阅复活（T04/J08），可靠序列/barrier/供应商世代标识 BLOCKED。
- [~] R3（本地 Mock 断言完成，真实验收 BLOCKED）：H09 模式校验、单页 metadata 自洽、严格契约拒绝信息、nil packet/空页语义（T09/T10 部分）；H10 游标契约保持 UNKNOWN、秒截断标记、越界时钟拒绝；**2026-12-05 已用真实上游探测**：`datetime` 按市场本地时区解释且 DST 感知（六月 EDT/十二月 EST 表现不同）、offset 锚点 boundary=inclusive、forward 决定方向且 count 含锚点（见 `docs/remediation/docs/upstream-probe-2026-12-05.md` P4/P5）；契约字段仍写 UNKNOWN，待与 MDS 确认后再提升版本；H11 coverage/expiry、跳过原因分类、周期刷新、日历过期不确认、夜盘隔离（T11/J17,J18 部分），供应商日历完整性与夜盘业务日契约 BLOCKED。
- [~] R4（本地 Mock 断言完成，真实验收 BLOCKED）：H12 wire 计费下沉 wsDo、wire/history/control 三桶、历史并发上限、全局 wire 计数（T12/T14 部分）；H13 singleflight 取消/提升/无泄漏（T13）；H14 控制面保留、有界公平、调度等待时间度量、301607 guard 进程内语义，真实额度数值与重启后 guard BLOCKED。
- [ ] R5：T15/T16、J24；逐门禁签署、版本身份/配置/证据，MDS F01–F22 独立执行。

不要因已完成 Mock 而勾选生产门禁；未授权真实联调可继续做历史 Mock，但保留 BLOCKED。

## 本地 Mock 状态（最近一次全量复验）

| H | 本地状态 | 仍然 BLOCKED |
|---|---|---|
| H01 | 验收完成 | 真实收盘竞价迟到窗口需真实样本 |
| H02 | 部分 | 按供应商 wire 序列号的精确缺口（供应商不提供）；下游序号、可靠 gap 形状与可按失效原因/区间定界已落地（Stage 1–3） |
| H03 | 验收完成 | reliable 序列分配前合并（依赖 H02/H04） |
| H04 | 部分 | 下游 connectionId/streamEpoch、epoch 变化关旧连接、`subscription_recovered` 恢复帧已落地（Stage 1–3）；供应商世代标识与可靠 barrier 待双方冻结 |
| H05 | 部分 | 稳定成交身份、供应商成交分类 |
| H06 | 验收完成 | 真实 WS 联调确认 |
| H07 | 验收完成 | 跨 epoch revision 已断言（`TestRevisionRestartsAfterEpochChange`）；剩 reliable 序号型行包装 |
| H08 | 部分 | snapshot watermark 与行级 `finalKnown` 已落地（Stage 2）；seed 与成交切点的成交量证明仍 fail closed |
| H09 | 部分 | 严格模式已在声明 probed 契约后实跑通过（P11）；默认仍关闭，MDS 侧契约确认待办 |
| H10 | 部分 | 时区/边界已在 2026-12-05 实测、2026-12-08 复测，本地部署已声明 `probed-2026-12-05`（strictReady=true）；跨页重叠已实测（inclusive 锚点 → 每个接缝恰好 1 行重复，无其它重复、步长 60s、顺序单调）；剩：半日×隔夜、MDS 契约冻结 |
| H11 | 部分 | 日历形状已实测；**2026-12-06 起美股 23/5**：会话表按 21:00–04:00 + 20:00–21:00 暂停修正，业务日按“≥21:00 归下一交易日”解析；夜盘可选 `quarantine`（默认）/`synthesize`（`LB_HUB_OVERNIGHT_MODE`）；年度完整性、与 MDS 的夜盘覆盖冻结 |
| H12 | 部分 | 真实供应商额度数值 |
| H13 | 验收完成 | — |
| H14 | 部分 | 真实额度数值；Mock 压力基线已落地（`TestPressureHistoryBurst*`，只记录不设 PASS 门限） |
| H15 | 部分 | 供应商成交分类、跨时段可靠序列化；夜盘可合成（`synthesize`）但仅限 `session=all` 且不声明已验证覆盖 |

`验收完成` 只表示 Mock/单元断言无缺口，不等于门禁 PASS。逐条测试映射见 `docs/remediation/docs/traceability.md`，每轮命令与结果见 `docs/remediation/docs/r1-progress.md`。
