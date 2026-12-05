# Hub 依赖与接入门禁

门禁必须有 commit/配置/驱动版本/证据/命令/退出码/日期；实际运行时校验当前部署身份、协议和能力。所有门禁初始 UNVERIFIED，未真实联调的结果不得标 PASS。Mock 允许开发，不等于生产门禁。原报告 H01–H11 P0、H12–H15 P1 原样追溯。

| Gate | 范围 | 必需证据 | 未通过行为 |
|---|---|---|---|
| G-H | 真实历史服务 | M0–M3；H09/H10 分页边界、H11 RTH 日历、H06/H07 行级隔离/最终性、H12–H14 保守配额；实际许可和历史权限；F01,F05,F06,F08,F10,F12–F16 | 禁止日常生产回源；M0/G-H 受控真实探测和验收可显式运行；本地 clean cache、Mock 开发仍可读 |
| G-S | 正式量化快照 | G-H + M4；数据完整/VERIFIED/无 DIRTY；文件及竞态测试 F16–F18；历史假定可用时间声明 | 禁止新正式快照；不破坏旧文件 |
| G-L | Legacy 暂定 Collector（可选） | G-H + M5 Legacy；真实 ACK/push/session、完整收盘复核、持久锚点、故障模拟、显式 opt-in；接受上游静默丢包不可观测 | Collector 关闭；历史仍可用 |
| G-R | Reliable Collector（可选） | G-H + M5；Hub H01–H11 P0 关闭且有真实证据，双方协商协议、实际部署匹配；F02–F11,F15,F19–F22 通过；Hub R0–R3/R5 相关联调 | 禁止可靠采集，不自动 fallback；标 DIRTY 并停采集 |
| G-O | 部署/压力 | M6，针对启用模式的门禁；H12–H15 压力与语义证据；实际资源、备份恢复、安全、故障隔离 | 不宣称完整生产验收；worker 保持1 |

G-H 中 F05/F08/F15 的历史路径、存储失败及行级校验采用 Mock 验收即可；涉及 Collector 的部分独立归 G-L/G-R，不形成 M5 前置循环。真实历史分页、日历、许可、权限必须真实验收。

G-L 不等于 G-R；Legacy 只能提供待对账数据，不能以 WS 完整性声明绕过 H01–H11。历史-only 不等待可靠 WS 整改。生产实时采集是否启用属于部署决策，默认禁用。G-H 只要求相关历史能力被实测或明确规避，不能把整个 Hub P0 都当作历史阻塞。

## H01–H15 责任矩阵

| ID | Hub 整改责任 | MDS 防护与测试 |
|---|---|---|
| H01 | 尾根定时确认、日历/迟到宽限 | 收盘全日复核；F01 |
| H02 | 上游 overflow 可观测及 gap | 标污染、强制 OHLCV；F02 |
| H03 | 下游关键帧不静默丢弃 | 慢消费者断线修复；F03 |
| H04 | 重订阅失败/epoch/恢复通知 | durable session、重叠修复；F04 |
| H05 | 乱序/迟到/重放与价格语义 | 不覆盖 VERIFIED，异常污染；F07 |
| H06 | 客户端独立 session filter | 逐行校验/日历；F08 |
| H07 | snapshot 行级确认/时间 | recent/snapshot 禁止作为历史复核；F09 |
| H08 | bootstrap barrier | 有界缓冲和 revision；F09 |
| H09 | 参数和空响应语义 | 区间 checkpoint/集合差、短页不代表完成；F10 |
| H10 | 时间格式与边界契约 | UTC↔真实游标时区探测；F10 |
| H11 | 日历刷新与夜盘业务日 | 版本化日历、未知不完整；F11 |
| H12 | 实际 wire 限流 | worker=1、low priority、配额保护；F12 |
| H13 | shared context / 优先级 | 独立持久 job、区间去重；F13 |
| H14 | 高低优先级公平/控制面保留 | 有界并发、压测退避；F14 |
| H15 | 占位价、跨时段排序、未知 session | 校验、隔离、对账；F07,F08,F11 |

Hub 整改任务在独立仓库执行；MDS 不直接修改 Hub，不导入 Longbridge SDK。R0–R5 见原报告第11节。每次部署变化重新判定相关 gate，禁用不匹配功能。

## 证据记录格式（拟实现，非通过证明）

```json
{"hub_commit":"UNVERIFIED","protocol_mode":"legacy","checked_at":null,"gates":{"G-H":"UNVERIFIED","G-S":"UNVERIFIED","G-L":"BLOCKED","G-R":"BLOCKED","G-O":"UNVERIFIED"},"evidence":[],"limitations":["No live Hub test executed"]}
```

证据文件不能仅靠手写 PASS 启用生产：记录探测结果/hash/实际部署身份，运行时验证必须的实际能力。当前旧 Hub 不提供自报 commit 时由受控部署版本证据绑定地址及构建指纹，变更须重新验收。禁止通过伪造 capability 或 gate 文件绕过。
