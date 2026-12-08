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


## Fetch receipt 与覆盖完整性分离（schema v2）
`storage/schema.sql` 是 v1 基线；`migration_2.sql` 在 Store.Open 的同一事务中新增 coverage_ranges.fetched_at（Unix 毫秒、0 表示未知），升级 user_version=2。已有 v1 不删除或重写任何行情、历史版本、事件或覆盖状态；旧记录没有可靠的获取时间，不能推测或回填。新版本打开 v2 不重复迁移；旧版程序拒绝 v2，回退须在停机状态使用迁移前备份。建议升级前停掉 owner，使用 SQLite .backup 备份，勿直接复制活动 WAL 数据库。
PutHistory 仅对 unknown、非空且整个查询页已经结束、每条 received_at 不晚于本地时钟的页面记录最早接收时间；同一事务提交行情和覆盖/receipt。该字段描述本次查询曾返回数据，不证明每个子区间都有柱，也不证明完整或已确认。空页、gap、未来时间、未结束页不产生 receipt；覆盖区间替换保留左右旧证据，失效/空页清除目标区间的旧 receipt。普通 Put 不更新 receipt。RefreshRanges 基于显式 maxAge（0..24h）仅跳过已验证或近期已获取 unknown 区间；未来 receipt 和恰好过期不复用。MissingRanges 与 coverage_complete 的语义完全不变。没有自动刷新、实时新鲜度保证、永久完整性认证或按历史快照回溯 receipt。

## Schema v3: 本地历史预算账本
migration_3.sql 新增 history_budget（scope/window_ms/last_at）、history_budget_symbols（累计规范化标的）、history_budget_attempts（窗口内预约）。v1/v2 自动事务迁移到 v3；不修改原行情、receipt 或 outbox。每次允许预约时清除已过期预约；拒绝时事务回滚，旧预约可暂留到下一次成功预约。每 scope 请求记录按配置上限有界，标的记录按历史最大配置有界；不宣称跨 scope 全局上界。窗口固定防止扩大窗口后旧记录被误判；回拨时 fail closed。交易数据和账本是不同事务，额度先提交是刻意的保守策略。旧版本拒绝 v3，升级前停机备份。


## L1 当前视图缓存
Store.Open 默认启用每 Store 一个有界 LRU（128 条目、16 MiB accounted_bytes）。键为完整 canonical Dataset identity、请求半开区间及 limit；值为 immutable JSON payload，命中后解码成独立对象，包括指针字段，保持 nil/empty 与原 API 语义。缓存读、缺失装载、事务提交及失效都在同一个 Store mutex 下，避免并发 miss 击穿及提交后陈旧视图。同一 dataset 有变动的 bar commit 或 coverage-only commit 会失效该 dataset 全部视图；由于 Coverage 返回相交原始证据且区间分裂可影响邻接查询，采用保守 dataset 粒度而非伪称精确区间失效。普通无变化 Put 不失效；提交结果不确定时也保守失效；提交前回滚不失效。不同 dataset 独立。Close 清空缓存，禁止关闭后命中。单 Store owner，不支持绕过 Store 的直接 SQLite 写入；磁盘缓存始终权威。GET /v3/history 在 live 和 offline 都使用此路径，历史 commit 读取/事件、Coverage planner、quota 不使用该 LRU。容量统计为 payload slice capacity+identity 长度，不是全进程堆/RSS 上限；map/list 固定条目开销、请求对象、编码暂存、未缓存大响应另计。无自动回源、无 TTL 确认、无额外持久化，schema 仍为 v3。超预算单条结果正常返回但不缓存。热点读取仍串行化于 Store.mu，未声称并行吞吐提升。

## Schema v4: durable reference repair tasks
migration_4.sql adds repair_tasks; v1/v2/v3 migrate transactionally without rewriting bars, versions, outbox, coverage receipts or quota ledger. Store.Open, under the existing exclusive owner contract, changes abandoned running claims to interrupted in the migration/open transaction. Earlier binaries reject v4; stop owner and back up SQLite before upgrading deployed databases. The queue is database-wide, at most 4096 pending/disposition-required rows; unique canonical dataset identity and exact interval; no silent eviction. Tasks use AUTOINCREMENT id, generation, raised_at, attempt count, attempted_at, fixed reason and status. Re-enqueue increments generation and retains an active claim until finish; an old attempt cannot mark a newer generation complete. Claim commits before execution; finish checks attempt/generation and current coverage in one Store transaction. A DB finish failure leaves a recoverable running claim, not a success. Reopen interrupts it; there is no lease or multi-owner support. List is owner-internal, id-ordered, 1..1000 per call. AcknowledgeRepair is an explicit trusted-owner deletion only after authoritative reconciliation and exact completed generation/attempt plus current verified reference coverage; never called by runner, not a proof or audit log of reconciliation. No permanent repair-task history after acknowledgement. Queue cap errors must be surfaced, not ignored; new work requires explicit disposition/capacity handling. No public repair endpoint or background dispatcher yet.

Store.RepairsForDataset provides bounded current repair paging by exact canonical Dataset identity and task ID, independent from history view LRU. No task mutations or quota effects. GET /v3/repairs uses it with fixed owner scope. No durable change cursor or pinned pagination; tasks can be updated/removed between pages.

## Schema v5: database identity and dataset-scoped snapshot/event cursors
migration_5.sql creates a singleton store_identity with a persistent random 128-bit database ID (32 lowercase hexadecimal characters) and an index on event_outbox(dataset_id,id). Existing v1..v4 data migrate transactionally; no rewrite of bars, versions, coverage, budgets or repair tasks. Store.Open validates identity and still recovers interrupted repair claims. Older binaries reject v5. Stop owner and back up before upgrading a deployed database; no user database was changed by development tests.
Store.ReadSnapshot binds the canonical Dataset key hash (SHA-256), database ID, latest dataset commit and its last event ID under the same Store mutex. Later pages reuse the exact pin, request half-open interval and next_from; a zero commit/event pair means a pinned empty dataset, never latest. Nonzero pins must identify an existing event for that dataset and the last event of its commit. Snapshot reads immutable bar versions only: not historical coverage, calendar, quotas, repair state or point-in-time knowledge before ingestion. Store.ReadEvents resumes strictly after a dataset event ID (zero is beginning), validates identity and existence, returns up to 1000 events, more flag and last delivered cursor; other datasets' IDs are not gaps. No implicit acknowledgement; persist the cursor after applying events. No outbox/version pruning yet: these APIs depend on retained events and versions. Cursor ID is not a credential or a cryptographic integrity proof. A restored/copied DB retains the identity: divergent restored branches can reuse old numeric IDs; clients MUST discard old cursors after restore/fork until an explicit identity rotation/restore workflow exists. No cross-dataset atomic snapshot or HTTP/WS transport yet. Numeric IDs are int64 Go values; future HTTP must preserve exact integer representation for JS clients.

## Schema v6: bounded explicit outbox retention
Migration adds outbox_retention(dataset_id,pruned_through) only; no historical data or event deletion at open. Store.PruneEvents(ctx,d,keep,batch) is an explicit owner-only embedded maintenance operation, keep=1..1000000 newest events, batch=1..2000 deleted oldest events per transaction. The retained latest event is always a valid fresh snapshot anchor, even if the deletion cuts an older commit's event prefix. Deletion and monotonic dataset-specific floor commit together under Store.mu; no event ID reuse, no change to bars, versions, commits, coverage, quota, or repair tasks. Missing datasets are no-ops. Cursor at or below a positive pruned_through, including zero, is conservatively expired; an omitted event cursor also expires. Existing old snapshot pins may expire even though historical bar versions are retained. Legacy global Events uses the max floor across datasets and rejects stale cursors conservatively. Other datasets' scoped cursors are unaffected. No background policy, API write route, time-based expiry, disk-space hard cap or bar version pruning. Repeated explicit bounded maintenance is needed to reach a configured retention target; a SQLite delete does not necessarily shrink the DB file. Stop owner and back up before schema upgrade; old binaries reject v6.
