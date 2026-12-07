# 对外接口与事件规范

## 当前开发接口
根模块 `hub.Handler`：GET /health（进程存活）、/v3/status（订阅状态）、/v3/quote?symbols=、/v3/kline?symbol=&period=&count=&adjust=&session=、/v3/events?symbol=（单标的 SSE）。除 health 外 Bearer Token；默认 localhost:44131。SSE seq 仅进程内，不是持久游标；断线后重新查询快照。内存演示 quote 明确 synthetic-demo。SQLite store 当前提供 Go 接口 Put/Read/Events；独立 persist demo，不直接集成 HTTP 或 live adapter。

## V3 生产目标契约（未实现）
GET /healthz /readyz /metrics /v3/capabilities /v3/diagnostics /v3/instruments /v3/quotes /v3/history /v3/calendar /v3/coverage /v3/events?after= /v3/stream；POST /v3/sync 创建授权同步任务。历史查询 [from,to)、limit、dataset identity、commit_id（0 latest），明确 coverage、quality、freshness、pending、next cursor。返回 DB UUID 和 snapshot commit；不能用 quote 时间戳作全局游标。Go 直调与 HTTP/WS 同语义。OpenAPI schema 与兼容 fixtures 待完善。

WS 上行 subscribe/unsubscribe/resume/ping；下行 ack/snapshot/event/gap/resync_required/error/pong。订阅 ID 与 connection epoch；原子读取快照+cursor，随后重放更大 ID。durable events at least once，幂等去重；慢客户端断开并恢复，报价和 forming update 可合并，成交缺失须标记。outbox 保留到期后返回 resync_required。禁止 URL token，TLS/私网认证。V2 /v1 兼容适配器单独验收，不隐式降级。

事件 envelope（目标）：schema_version, db_id, event_id, commit_id, source_epoch, source_seq, event_at, received_at, dataset, type, payload。基础 storage 只支持 bar.observed/bar.revised，新增 bar.confirmed、data.gap、data.restored、permission.changed 等须接入权威确认后发布。

错误：invalid_request 400、unauthorized 401、forbidden 403、quota_exceeded/capacity_exceeded 429、unsupported 501、upstream_unavailable 502、storage_unavailable 503、resync_required 409。精确状态映射以版本化契约为准；当前 handler 为 MVP 子集。
