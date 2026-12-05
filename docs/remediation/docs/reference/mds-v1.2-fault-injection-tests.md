# 故障注入与回归测试矩阵

所有场景初始 NOT RUN。单元/集成用合成 fixture 和可控时钟、临时 DuckDB；Mock Hub 控制响应与 WS 时间顺序。真实账户只显式授权联调；不主动耗尽额度、不故意压垮真实 Hub。Go 测试实现、实际执行及证据由 Codex 按 TASKS 完成。

| ID | 注入与场景 | 断言 / 恢复验收 | 阶段 |
|---|---|---|---|
| F01 | 15:59/提前收市最后 bar 没有确认 | 历史收盘全日对账补末根；无虚构分钟 | M3/M5 |
| F02 | 上游 overflow，现有390行但 OHLCV 错误 | gap 后 DIRTY；不只补缺行，历史 diff 修正 | M5 |
| F03 | 慢消费者，关键帧 send queue 满 | Reliable gap/断开可检测；其他消费者无阻塞；恢复补数 | M5 |
| F04 | 上游断3分钟、重订阅失败、下游仍在线 | DEGRADED；不以 health=ok 清污染；重订阅成功再复核 | M5 |
| F05 | 下游断线、磁盘/Writer 中断，kill before mark | durable session 锚点恢复未提交范围，旧数据无假完整 | M3/M5 |
| F06 | 相同区间在复核取数后再次污染 | 旧 run 仅解除 captured ID/version；新 ID active，strict拒绝 | M3 |
| F07 | 迟到/重复/乱序、未知成交身份、占位价格 | 不错误去重合法成交；异常隔离；历史优先 | M3/M5 |
| F08 | RTH/all 双客户端升级、未知 session、盘后混入 | 按实际行过滤并校验日历，不串 SeriesKey | M3/M5 |
| F09 | snapshot 与 delta 竞态，snapshot 无行级 final | 只内存预热；不覆盖 confirmed/verified；有界缓冲 | M5 |
| F10 | cursor inclusive/exclusive、UTC偏移、短页/空页/nil、冲突重复 | 严格推进、无静默遗漏/无限循环；按交易日验证 | M0/M2/M3 |
| F11 | DST、提前收市、日历过期超过覆盖范围 | 版本刷新，未知时段不能 COMPLETE；夜盘未验收拒绝 | M3/M5 |
| F12 | 301606/301607、429、重启 | guard/退避生效，clean cache 可读，dirty不解除 | M2/M3 |
| F13 | leader HTTP cancel + 重叠 job、lease 超时 | 共享任务独立；旧 fencing token 拒绝提交 | M2 |
| F14 | 20并发历史客户端 + 实时负载、队列饥饿 | 资源有界，低优先级可延期；记录 wire、延迟、恢复，G-O 后调 worker | M6 |
| F15 | 复核后晚到低质量值、重复 gap event | 不覆盖 VERIFIED；重复事件不增版本，新事件必增 | M1/M3/M5 |
| F16 | 多区间分页中断、事务 rollback、部分成功 | 页原子；无法全覆盖不解除；复查任务恢复 | M1/M2/M3 |
| F17 | 构建快照期间版本变更、DIRTY 事件、rename后崩溃 | 禁止发布过期文件；BUILDING恢复重验 | M4 |
| F18 | 已发布快照后发现污染、重跑 | 旧 hash 不变；advisory 可读；新快照须重新通过 | M4 |
| F19 | 可靠 capability 缺失或部署 commit 变化 | fail closed，不自动降级；历史可用 | M5 |
| F20 | 同scope seq重复/跳号/不同payload、过滤后事件 | 同payload幂等；真正缺口标DIRTY；不能比较不同scope | M5 |
| F21 | epoch变化、连接 ID 变化、旧连接迟到帧 | 不跨世代覆盖；全影响范围复核 | M5 |
| F22 | Legacy 无序号静默丢包、健康正常 | 活跃 session 始终待复核；历史内容对账方可 verified | M5 |

补充 SQL：`tests/sql/schema_smoke.sql` 测新旧污染竞态结构；`tests/sql/migration_v11_fixture.sql` 在仅 0001 的临时库执行，随后 0002，再执行 `migration_v12_assert.sql`。两者必须验证旧数据原值、版本、告警及 dirty 保留。SQL 测试不代替 Go 事务/租约/快照/协议测试。

验收记录：测试 ID、fixture hash、版本、命令、退出码、期望/实际、失败原因、真实或 Mock。建议 `go test ./...`、`go test -race ./...`、`go vet ./...`；目标平台 CGO 实际测试。真实性/授权/许可、量化快照质量及压测只在实测后通过。
