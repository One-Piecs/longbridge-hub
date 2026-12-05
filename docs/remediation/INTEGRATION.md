# market-data-service V1.2 联调验收规范

参考原包中的 `docs/reference/mds-v1.2-hub-integration-gates.md` 和 `mds-v1.2-fault-injection-tests.md`，不是替换 MDS 规范。实际 MDS 仓库尚未读取/编译；仅对照其 V1.2 开发包。双方应确认具体 protocol handshake、epoch 切换策略、snapshot 行包装及 watermark 语义，冻结后才接入。

## 1. 责任边界和开发并行
Hub R0–R5 负责 wire/订阅、可靠消息和历史单页；MDS M0–M6 负责 durable 锚点、DIRTY、历史区间分页与 checkpoint、版本化对账、快照。历史优先：MDS M0–M4 不依赖 reliable collector，G-H 只要求相关历史能力实测或明确规避。Hub 不写 DuckDB、不清除 MDS DIRTY，不强制 MDS 使用实时数据。MDS 不访问 Longbridge SDK、不重复建立上游连接。

## 2. 联调流程
1. 固定 Hub commit/build ID、MDS commit、配置 hash、Go/SDK/driver、协议与日历版本，记录真实部署身份；先 Mock 通过再受控真实历史探测。
2. 从 `/v1/kline/history` 取已结束 SOXL.US RTH，显式 `period=1m&adjust=none&session=intraday`。验证 candle.time 秒/ISO UTC、历史游标时区与边界、日历、空/短页；历史额度错误不当空页。记录权限与缓存许可。MDS 查覆盖、按缺口补数、同区间再次查不回源。
3. Legacy 可选：显式 opt-in，订阅实际行时段过滤；先记录 durable session 锚点，confirmed 仅暂定，快照只预热；收盘全日 OHLCV 对账，包括390行但内容错误的情况。重连从未复核起点或最近3日保守扩大，拒绝缺口/未知日历快照。
4. Reliable 可选：协商必需 feature/identity/scope、ACK 与 snapshot barrier，执行 gap/overflow/断线/epoch/seq 场景。Hub 断开旧连接时 MDS 标污染，重连只表示 transport ready。MDS 按历史复核修复，历史低额度时保留 DIRTY，clean cache 可读，不自动降级。
5. MDS 并发对账按捕获的 dirty_id+detected_version 清除；新污染保留。已验证历史不被低质量事件覆盖。正式快照必须完整VERIFIED且无 active DIRTY，在发布事务重验版本；已发布文件不变，后续问题 advisory。
6. 对照一日历史与 MDS Parquet 的时间戳、OHLCV、实际 session、行数及内容 hash；差异逐根审计。用相同 snapshot 重跑量化回测时不回源。Hub 只需提供数据契约证据；不宣称策略盈利。

## 3. 五类门禁（初始全部 UNVERIFIED）
| Gate | 证据 | 阻塞行为 |
|---|---|---|
| G-H | H09/H10、H11 RTH、H06/H07历史行校验、H12–H14保守配额；真实历史权限、游标/日历、MDS M0–M3及 F01,F05,F06,F08,F10,F12–F16 对应历史路径 | 禁止生产回源；受控探测、Mock及clean cache允许 |
| G-S | G-H + MDS M4；F16–F18；VERIFIED、无DIRTY、快照发布一致性、可用时间依据 | 禁止新正式快照；旧文件不变 |
| G-L | G-H + Legacy M5；真实ACK/行session、收盘复核、durable锚点、故障模拟、显式opt-in | Collector关闭；历史独立 |
| G-R | G-H + M5；Hub H01–H11 P0 关闭且真实证据，R0–R3/R5，双方协议冻结；F02–F11,F15,F19–F22 | 可靠采集关闭；标DIRTY，不自动fallback |
| G-O | M6 + R4/R5；H12–H15压力/语义、资源、备份、恢复、安全、隔离；针对启用模式的门禁 | 不宣称生产验收，历史worker=1 |

G-H 的 F05/F08/F15 仅历史与存储路径可 Mock，Collector 部分独立归 G-L/G-R。G-H/G-S 不等待 G-R，G-L 不等于 G-R。G-R 并不授权跳过历史复核。门禁证据绑定部署身份/配置版本、命令及退出码；仅手填 PASS 无效。任何 build/协议/配置变化重新验收受影响门禁。

## 4. MDS F01–F22 映射（全部待执行）
| F | Hub 侧证据 | MDS 侧验收 |
|---|---|---|
| F01 | J01,J02 | 收盘全日复核 |
| F02 | J03,J04 | 完整行数也修复内容 |
| F03 | J05,J06 | 慢客户端中断检测 |
| F04 | J07,J08 | 上游恢复不清污染 |
| F05 | J09,J24 | durable锚点、writer/kill恢复 |
| F06 | J24 | 捕获版本与污染竞态 |
| F07 | J10,J11,J18 | 乱序、重放、历史优先 |
| F08 | J12,J18 | 行级session隔离 |
| F09 | J13,J14 | barrier及未知final预热 |
| F10 | J15,J16 | 游标和覆盖完整性 |
| F11 | J17,J18 | 日历过期/夜盘隔离 |
| F12 | J20 | guard与clean cache |
| F13 | J21 | 独立job、fencing |
| F14 | J19 | 压测、worker门禁 |
| F15 | J11,J24 | 低质量不覆盖VERIFIED、gap幂等 |
| F16 | J24 | 页事务/独立checkpoint |
| F17 | J24 | 快照发布竞态 |
| F18 | J24 | 旧hash与advisory |
| F19 | J22 | 能力/身份fail closed |
| F20 | J23 | scope/seq连续性 |
| F21 | J09,J23 | epoch/旧帧隔离 |
| F22 | J03,J04 Legacy变体 | 会话持续待复核 |

## 5. 联调交付物
双方 evidence 文件、固定协议及实际脱敏样例、历史探测日期与命令、事件序列/断线追踪、OHLCV diff、MDS 修复与快照 hash、测试报告、未决事项和回退步骤。先停止 Collector 再回退 Hub；未复核区间持续标DIRTY，保留旧快照。任何真实验证未执行必须明确 BLOCKED/NOT RUN，禁止将 Mock 当生产通过。
