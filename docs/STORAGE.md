# SQLite / 缓存 / 事务设计

## 层级和数据目录
L1 有界 LRU、报价和形成柱 Ring Buffer；L2 本机 SQLite WAL；L3 Parquet 可选。目录包含 market.db、WAL/SHM、备份和归档；OAuth 与 token 在独立安全存储。禁止多机器直接打开同一 WAL DB。一个指定 Owner 持有进程锁；当前 store 的 mutex 仅保证单 Store 实例写入串行，进程锁尚未实现。

## 已交付 schema
`storage/schema.sql`：datasets、commits、bar_versions、bars、event_outbox、coverage_ranges（当前覆盖证据）。Put 单事务写当前柱、不可变版本、提交序号与事件。Read 可按 commit ID 读取当时版本。Events 使用 event ID 游标。两种游标不同，均为本数据库内标识。无持久化清理任务；不宣称完整覆盖、恰好一次投递或生产级故障恢复。

## Coverage 基础实现
`Store.Put` 不产生覆盖证据。`Store.PutHistory` 在同一事务内写入历史柱、版本、Outbox 和显式覆盖证据；`Store.Coverage` 查询相交的当前证据，`MissingRanges` 返回请求半开区间中非 verified 的部分。区间替换只覆盖指定范围，保留左右旧证据；重叠或非法证据拒绝。空柱批次只有在显式提供证据时允许，verified 空区间仍必须有可核实的无成交/闭市或上游完整响应证据。生产调用者必须串行化同一 dataset 的证据获取并验证提供方响应、分页完结及日历；本层不能仅靠 evidence 字符串证明事实。当前没有自动回源、历史覆盖快照或覆盖变更事件；仅覆盖变化时返回的 bar commit ID 可能为 0。禁止将最新覆盖证据用于历史 commit 的完整性断言。

## 后续 schema
instruments、quotes、bar_checkpoints、trading_calendars、trading_sessions、corporate_actions、sync_jobs、quota_usage、data_gaps、snapshot_manifests、retention_pins、schema_migrations。Coverage 状态 verified/gap/unknown，以日历和来源查询证据确认；查询区间 [start,end)，合并同类缺口，独立记录休市、停牌、无成交。分页后原子提交行情与覆盖。不得以 min/max 或条数判断完整。

## Cache-first & SWR
首次查询 SQLite/内存，带 quality/coverage/freshness 返回可用数据；后台合并相同请求，补齐缺口；完成事务后事件触发图表刷新。离线可用历史研究，实时信号仍受质量门槛。基础 1m/1D 优先，衍生周期可靠聚合或按需回源。完整基础序列不足时禁止伪造；优先保存权威数据和复权版本。

## 容量和保留
可选 10/20/50/100 GB 预算；分钟数据按用户配置及许可，日线可保留可获得历史；逐笔/深度默认不永久归档。估算：100 标的 × 252 天 × 3 年 × 1380 分钟 × 180 B ≈18.78 GB，不含 WAL、版本、其他周期和备份；需实测。清理顺序：可重算衍生 -> 过期实时快照 -> 按许可的冷数据；不能静默删除被快照引用的数据。

## 写入与故障恢复
SQLite FULL、busy_timeout、foreign_keys、WAL；每连接设置 pragma，批量 500–2000 行为起点；确认柱/修正优先。生产实现单 writer queue、大小/延时阈值、背压、事务重试、WAL checkpoint、磁盘配额、故障诊断。写入失败暴露 durability degraded，暂停依赖持久化确认的事件。备份使用 online backup 或完整关闭后复制，验证 integrity_check；恢复检查 schema 版本、DB identity、snapshot pins。根模块已编译 store，真实 Go SQLite driver 尚待依赖下载与测试。
