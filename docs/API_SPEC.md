# 对外接口与事件规范

## 当前开发接口
根模块 `hub.Handler`：GET /health（进程存活）、/v3/status（订阅状态）、/v3/quote?symbols=、/v3/kline?symbol=&period=&count=&adjust=&session=、/v3/events?symbol=（单标的 SSE）。除 health 外 Bearer Token；默认 localhost:44131。SSE seq 仅进程内，不是持久游标；断线后重新查询快照。内存演示 quote 明确 synthetic-demo。SQLite store 当前提供 Go 接口 Put/Read/Events；独立 persist demo，不直接集成 HTTP 或 live adapter。

## V3 生产目标契约（未实现）
GET /healthz /readyz /metrics /v3/capabilities /v3/diagnostics /v3/instruments /v3/quotes /v3/history /v3/calendar /v3/coverage /v3/events?after= /v3/stream；POST /v3/sync 创建授权同步任务。历史查询 [from,to)、limit、dataset identity、commit_id（0 latest），明确 coverage、quality、freshness、pending、next cursor。返回 DB UUID 和 snapshot commit；不能用 quote 时间戳作全局游标。Go 直调与 HTTP/WS 同语义。OpenAPI schema 与兼容 fixtures 待完善。

WS 上行 subscribe/unsubscribe/resume/ping；下行 ack/snapshot/event/gap/resync_required/error/pong。订阅 ID 与 connection epoch；原子读取快照+cursor，随后重放更大 ID。durable events at least once，幂等去重；慢客户端断开并恢复，报价和 forming update 可合并，成交缺失须标记。outbox 保留到期后返回 resync_required。禁止 URL token，TLS/私网认证。V2 /v1 兼容适配器单独验收，不隐式降级。

事件 envelope（目标）：schema_version, db_id, event_id, commit_id, source_epoch, source_seq, event_at, received_at, dataset, type, payload。基础 storage 只支持 bar.observed/bar.revised，新增 bar.confirmed、data.gap、data.restored、permission.changed 等须接入权威确认后发布。

错误：invalid_request 400、unauthorized 401、forbidden 403、quota_exceeded/capacity_exceeded 429、unsupported 501、upstream_unavailable 502、storage_unavailable 503、resync_required 409。精确状态映射以版本化契约为准；当前 handler 为 MVP 子集。


## 历史缓存服务（Phase 5）
`historyapi.New(reader, filler, config)` 提供两个经过 Bearer 认证的接口。Source、Scope、Basis 由所有者启动时固定，拒绝客户端覆盖。所有时间为 UTC Unix 毫秒；单次区间最大 31×24 小时。
- GET /v3/history?symbol=AAPL.US&period=1m&session=regular&adjustment=none&from=...&to=...&limit=1000：只读本地数据，绝不回源。返回 dataset、mode=cache_only、bars（Observation）、unverified_ranges、coverage_complete、可选 next_from。覆盖状态与返回行是否分页是不同概念；next_from 是下一根尚未返回的开盘时间，下次作为 from，非固定快照游标。`Store.View` 在同一 Store 写锁保护下读取最新 bars 与当前覆盖；必须保持单一数据库所有者；不声称跨页一致、实时新鲜或历史覆盖快照。
- POST /v3/sync：JSON {symbol,period,session,adjustment,from,to}，显式同步，30 秒 context deadline，最多 4096 字节。仅在配置 Filler 时可用；离线返回 501 sync_disabled。返回已持久化页数 pages、unverified_ranges（错误时可能 null 表示未知）、coverage_complete、可选 error。页预算耗尽为 200 + page_budget_exhausted（部分完成，无后台任务）；限流 429 rate_limited + Retry-After；标的预算耗尽 429 symbol_budget_exhausted；队列满 429 busy；取消/超时 504；其他同步错误 502，不暴露内部错误文本。GET 不会隐式触发 POST。
- `persist/cmd/hub-cache` 离线命令读取已有 <data>/market.db，获取同一 owner.lock，监听 127.0.0.1:44131，要求至少 16 字符的 LB_HUB_TOKEN。该命令不启动 SDK、不调用 OAuth，也不创建缺失的 market.db；SQLite 仍按既有 persist.Open 执行 schema/WAL 初始化，并非文件系统只读模式。应先停止同目录 live owner。示例（已有匹配 dataset 的数据库）：(cd persist && go run ./cmd/hub-cache -data /path/to/data -source longbridge -scope local-scope -basis date-v1)。默认 live server 尚未挂载该 handler；仅合成源的 HTTP→Guard→Engine→SQLite→重启测试已编写，真实驱动 CI 待验。不要将未知 coverage 当作完成或自动重试依据。尚无 pinned snapshot cursor、自动回源、持久化额度账本。


## Live 持久化启动（显式启用）
LB_HUB_PERSIST=1 且 LB_HUB_PERSIST_ALLOWED=1（所有者确认保留许可）启用。必须设置 opaque LB_HUB_DATA_SCOPE、LB_HUB_HISTORY_REQUESTS、LB_HUB_HISTORY_SYMBOLS、LB_HUB_HISTORY_WINDOW、至少16字符 LB_HUB_TOKEN 和 LB_CLIENT_ID。沿用 LB_HUB_DATA 或默认目录；成功建立 QuoteContext 后，在同一 owner.lock 下自动初始化 market.db；无启动历史下载。所有者配置的本地预算按进程生效，重启丢失，非官方额度。固定 source=longbridge、basis=date-v1；账户或权限范围变化时更换 scope，不要混用。GET /v3/history、POST /v3/sync 与已有实时路由共用 loopback listener；GET /v3/kline 在持久化模式下认证后返回 501 use_explicit_sync，防止绕过 guard。未启用时保持原有路由。只写用户显式请求且 provider 接受的历史页，当前 coverage/确认保持 unknown；不自动采集 quote/trade，不自动回源，优先调度与持久化额度账本待开发。Offline hub-cache 使用同一 data/scope/basis，需先停止 live。新增 live+persist 模块集成尚待 CI 和真实授权验证。


## 可选近期获取复用（schema v2）
GET /v3/history 仍绝不回源，新增 coverage_ranges（与请求相交的原始证据区间，可能超出请求边界），各区间可带 fetched_at（UTC ms，未知省略）。POST /v3/sync JSON 新增可选 max_age_seconds 整数 0..86400；默认 0 保留原严格行为，非零允许复用近期非空、已结束但仍 unknown 的获取证据。明确 gap、无 receipt、过期和未来时间不复用；verified 仍按原策略跳过。返回 refresh_pending_ranges：仅执行非零策略并成功计算时为数组，空数组表示当前无待刷新区间，不等于完整；null 表示未评估。unverified_ranges 及 coverage_complete 仍独立按 verified 计算。pages=0 可能是复用近期记录，不表示历史完整；未启用此能力的 Filler 返回 501 refresh_policy_unsupported。例：同一完整日请求增加 "max_age_seconds":600，第一次取得非空页，十分钟内再次请求可为 pages=0、refresh_pending_ranges=[]、coverage_complete=false。v1 既有记录的 fetched_at 默认为 0，首次需显式获取后才有复用资格。GET 无变化、离线 POST 仍拒绝；无自动下载和后台任务。

## 持久化预算行为（schema v3）
原有启动环境变量和 API 保持不变；LB_HUB_HISTORY_WINDOW 须为 1ms..24h 整毫秒。持久化 live 的同 data/scope 重启不重置本地请求及标的预算。429 rate_limited/Retry-After、429 symbol_budget_exhausted 保持原语义。账本错误、时钟回拨、已记录窗口不匹配当前通过 502 sync_failed 返回，不暴露内部错误。近期缓存复用不预约预算；GET 始终零回源。旧版本历史用量未知，v3 从第一次实际预约开始记录；不能以此推断官方剩余额度。禁止通过删除账本、切换 scope 或非持久化模式绕过限制。

## 历史同步优先级
POST /v3/sync 新增可选字段 `"priority":"interactive"` 或 `"priority":"prefetch"`；省略/空字符串为原默认 interactive；不支持的值 400 invalid_request。无 priorityFiller 的注入实现对显式优先级返回 501 priority_unsupported。可同时使用 max_age_seconds，原有 response schema、30s deadline、429 busy、分页及预算语义不变。持久化 live 的 Engine 已接线，无需新环境变量和数据库迁移；offline sync 仍禁用，GET 仍只读缓存。prefetch 仍是同步 HTTP 请求、只在显式客户端请求时运行，不创建后台任务。调度粒度是一页加事务或无回源的规划轮次；已发出的请求不取消抢占，优先级不意味着真实 SDK 实时 RPC 保证。

## Singleflight 与额度诊断
Persistent live 的 POST /v3/sync 可合并完全相同的并发请求，返回新增可选 joined=true（加入已有 flight 时）。pages 表示共享执行提交的页数，可能在多个响应中相同，不可累计推断请求预算；coverage 和 refresh 语义不变。GET /v3/quota（Bearer、无 query 参数）返回 mode=local_safety_budget、scope、as_of、window_ms、requests_limit、requests_used、requests_remaining、symbols_limit、symbols_used、new_symbols_remaining、retry_after_ms、可选 last_at、sync 对象（active_flights、waiters、started_total、joined_total）。时间戳/时长为 ms。requests_used 只计尚未过期的预约，而不是表总行数；retry_after_ms 只表示请求窗口，不代表新增标的许可，符号 cap 降低时剩余新标的数为零。空账本按当前配置显示零使用，不创建记录；查询不预约、不清理、不回源。窗口不匹配、时钟回拨、存储错误返回 503 quota_unavailable。offline 不具备当前 owner 配置，返回 501 quota_disabled。sync stats 是本进程快照，与 DB 预算采样不构成跨组件原子快照；重启归零。当前未提供真实上游 RPC 次数、队列等待时延或官方额度查询。无需 schema 升级。


## L1 cache diagnostics
GET /v3/cache（Bearer，无 query 参数）在 persistent live 与 offline cache CLI 返回 Store 进程内 LRU 的 entries、accounted_bytes、max_entries、max_bytes、hits、misses、evictions、invalidated、bypassed；计数重启归零，scope 为该 Store 全局聚合，不返回其他 dataset 身份或行情。无 cache 诊断能力的注入 reader 返回 501 cache_diagnostics_disabled。无回源、无额度预约。GET /v3/history 响应保持兼容；mode 仍为 cache_only，L1 命中不声明新鲜度或覆盖完整。未改变其他路由。

## Cached history quality audit
GET /v3/audit in persistent live and offline HTTP. Bearer required; query symbol, period, session, adjustment, from, to, calendar_version are required, single occurrence, no other keys. Only full elapsed exchange-local day (absolute half-open Unix ms), regular unadjusted longbridge 1m or 1d. Explicit bundled version longbridge-openapi-go-v0.31.0@2026-12-08 for US/HK/CN 2026; no latest alias, auto-roll or network lookup. Response is CachedDayAudit: dataset, interval, as_of, coverage_ranges, unverified_ranges, coverage_complete, calendar report including expected/observed and timestamp differences. Server samples as_of, not a caller-selected historical snapshot. Unknown day (outside snapshot, unknown half-day) remains unknown; grid match is not verified evidence. Invalid query/interval 400, unavailable version 404 calendar_version_unavailable, unsupported semantics 501 audit_unsupported, paginated view 422 audit_truncated, storage/invalid cached observations 503 audit_unavailable. Cache-only; no writes, quota reservation or upstream calls. A race with newer observation receipt may cause 503 rather than silently use unavailable observations.

## Read-only repair diagnostics
GET /v3/repairs?symbol=AAPL.US&after=0&limit=100 on persistent live and offline cache HTTP. Bearer required. symbol required; after defaults to 0 and is nonnegative task ID; limit defaults to 100, range 1..1000. Unknown/duplicate/empty parameters rejected (400). Fixed server source/scope/basis, regular unadjusted 1m reference dataset; cannot query other scopes. Response contains dataset, tasks (current pending/disposition-required task rows ordered by id) and optional next_after (last returned ID, only if more rows). This is not a pinned snapshot, event cursor, freshness assertion or authoritative repair proof; status reflects last attempt. In particular reference_verified may become stale as coverage changes. Read-only, no dispatch, no quota reservation, no mutation or task acknowledgement. Unsupported reader/source/basis 501 repairs_disabled; read/identity errors 503 repairs_unavailable without internal details. No public task write endpoints.

## Embedded snapshot/event cursor foundation (schema v5)
Store.ReadSnapshot(ctx,d,interval,limit,pin) returns SnapshotPage{cursor,bars,next_from}; nil pin captures latest dataset-specific commit plus last event under owner mutex; zero commit denotes an empty pinned snapshot. Subsequent pages retain the pin and use next_from for the next inclusive start. Store.ReadEvents(ctx,d,after,limit) returns EventPage{cursor,events,more}; resume with SnapshotCursor.EventCursor only after consuming all snapshot pages, then advance only after successfully applying returned events. Event stream is dataset-wide, not restricted to the snapshot interval. Both methods are cache-only, at most 1000 returned rows, and reject wrong database/dataset or unavailable cursor; no historical coverage claim. These are embedded Go methods, not new HTTP endpoints. Current /v3/history and legacy /v3/events behavior unchanged. Outbox retention, restore/fork cursor invalidation workflow, exact wire integer encoding and WS resume remain pending.
