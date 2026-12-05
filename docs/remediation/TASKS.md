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
- [~] R1：进行中。H05 已对不可区分成交、seed 重叠和旧桶迟到标记歧义并通知对账，稳定成交身份及 revision/gap 尚未实现。H06 已实现客户端请求时段与共享时段分离，并过滤快照和推送；取消、重连及完整 T07 尚待验证。H08 已增加有界暂存和冲突快照失效，完整发布 barrier 尚未实现；H07 已接入行级 final/observed 赋值、未知时段不判最终、最近缓存随歧义失效，迟到 revision 仍归入 H05 未完成；H01、H15 剩余部分及 T01/T06–T08、旧 JSON 对照未完成。见 `docs/r1-progress.md`。
- [~] R2：H02 已加入进程期溢出计数和 health 可见性，并将缺失日历时的刷新移出 push worker；H03 已区分可靠与可合并帧：可靠帧遇到下游背压先发 gap 再断开，临时行情帧按可合并计数丢弃，health 暴露 downstream 丢/溢出计数，仍未实现独立控制路径、发送队列级合并与 T03/J05–J06。H04 已实现 epoch、恢复状态机、重订阅返回值/有界退避与 barrier 标记，缓存跨 epoch 失效、旧 epoch 包丢弃、可靠 barrier 与 T04/T05/J07–J09 仍未完成。见 `docs/r1-progress.md`。
- [~] R3：H09 缺失响应错误处理已实现；H10 已记录游标契约元数据（timezone/boundary 保持 UNKNOWN、版本 `r0-unverified`、秒截断不回填）并拒绝越界时钟参数，真实游标边界探测仍 BLOCKED，H11 已记录日历 coverage/version/expiry；严格历史模式、T09–T11 与真实历史证据仍未完成。见 `docs/r1-progress.md`。
- [~] R4：H13 已实现共享上下文、最后等待者取消及排队任务优先级提升；H14 已增加控制面有界队列预留和高低优先级公平调度；H12 已在 `wsDo` 单一入口按实际 wire 命令计数并在 health 暴露，尚未把限流计费移到该入口。完整 T12–T14/J19–J21、H15 剩余部分和压力基线仍未完成。见 `docs/r1-progress.md`。
- [ ] R5：T15/T16、J24；逐门禁签署、版本身份/配置/证据，MDS F01–F22 独立执行。

不要因已完成 Mock 而勾选生产门禁；未授权真实联调可继续做历史 Mock，但保留 BLOCKED。
