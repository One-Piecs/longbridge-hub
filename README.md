# Longbridge Hub V3 — 完整开发包 / development baseline

独立重写的只读 Go 行情网关初始实现，不依赖旧版 Hub 内部代码。此包包含源码、持久化初始实现、完整设计、路线和验收规范；不是可替换 V2 的生产版本。

## 运行离线演示
需要 Go 1.24+。演示行情为合成数据，明确标识 `quality=demo`、`source=synthetic-demo`，不得用于实际研究或交易。

```sh
go test -race ./...
go vet ./...
go build ./cmd/hub-demo
LB_HUB_TOKEN=local-demo-token go run ./cmd/hub-demo
```

另一个终端：

```sh
curl http://127.0.0.1:44131/health
curl -H 'Authorization: Bearer local-demo-token' 'http://127.0.0.1:44131/v3/status'
curl -H 'Authorization: Bearer local-demo-token' 'http://127.0.0.1:44131/v3/quote?symbols=US:AAPL,HKEX:00700,SSE:600519'
curl -N -H 'Authorization: Bearer local-demo-token' 'http://127.0.0.1:44131/v3/events?symbol=AAPL.US'
```

## 官方 SDK 适配器（部分真实联调）
`live/` 为根模块中的独立 CLI Package，依赖官方 SDK v0.33.0，需要 Go 1.24+。已在 go1.27.4 darwin/arm64 编译、vet 并通过 `-race` 单元测试；OAuth、美港 A 股报价、日线及分钟线历史已部分真实验证（见测试报告）。不要将这个适配器当作已经可用于生产的实现。

```sh
go build -o bin/longbridge-hub-v3-dev ./live
LB_CLIENT_ID=your_registered_oauth_client_id LB_HUB_TOKEN=your_random_token go run ./live
```

需要已注册的 OAuth client ID 和有行情权限的长桥账户。不能同时运行旧 Hub 并占用同一账户长连接。权限未核验时返回 `quality=unknown`，K 线确认及结束时间未知时返回 null，OpenBar 不应据此生成已确认结构。

## 当前 API

- `GET /health`：仅进程存活，不是长桥在线状态。
- `GET /v3/status`：本地订阅状态，不是上游实时权限证明。
- `GET /v3/quote?symbols=AAPL.US,700.HK`：批量报价查询。
- `GET /v3/kline?symbol=AAPL.US&period=1d&count=100&adjust=none&session=regular`：普通 K 线（适配器待验证；演示返回 501）。
- `GET /v3/events?symbol=AAPL.US`：单标的 SSE；慢客户端断开，重新连接前先拉取快照。事件序号不是可靠补发游标。

除 `/health` 外，必须提供 Bearer Token；默认仅绑定 loopback。HTTP/SSE 是开发验证接口，不与 V2 `/v1/stream` 协议兼容。

## 当前能力与边界

已实现标的规范化、Provider 接口、订阅引用计数、单 Provider 复用、订阅上限、快照内存缓存（推送）、有限队列、旧时间戳过滤、歧义错误隔离和 HTTP/SSE 鉴权。当前未实现可靠自动重连、订阅对账恢复、权限判断、正式 WebSocket 多频道、长历史分页、历史修订、交易日历、实时报价合成 K 线、盘前盘后及夜盘 K 线、请求微批和限流。已另行提供 SQLite 持久化代码（storage/、persist/），尚未与 live/HTTP 接入整合；真实驱动测试已在本地 macOS arm64 通过（见 docs/TEST_REPORT.txt）。生产模式需要以上功能及真机测试。

参见 `docs/DESIGN.md`。以上早期开发能力说明保留历史背景，当前架构迁移状态见 [V3 Architecture Consolidation](docs/ARCHITECTURE_CONSOLIDATION.md)。

## SQLite 持久化开发验证（根模块）

`storage/` 基础模型与 database/sql Store、`persist/` 的 modernc.org/sqlite v1.34.5 真实驱动集成测试已通过本地 `go test -race`（macOS arm64）。SQLite schema、提交级快照、版本及事件 outbox。`coverage_ranges` 预留，不声称覆盖完整。

```sh
go test -race ./persist/...
go run ./persist/cmd/hub-cache-demo -db ./data/demo.db
```

一键基线：`bash scripts/verify.sh`（或 `make verify`）。

此演示只写明确标识的合成数据，不要用现有真实行情 DB。`Read(..., commitID, ...)` 用提交版本锁定历史；`Events(afterID, limit)` 用于持久事件游标。当前不提供真正的时间点完整历史、WS 补发或自动同步。

## 设计与实施清单

- [架构与 ADR](docs/ARCHITECTURE.md)
- [数据语义](docs/DATA_SEMANTICS.md)
- [缓存、SQLite 与恢复](docs/STORAGE.md)
- [Provider、连接与调度](docs/PROVIDER.md)
- [API / WS 契约](docs/API_SPEC.md)
- [OpenBar 集成](docs/OPENBAR_INTEGRATION.md)
- [安全、许可与部署](docs/SECURITY.md)
- [开发路线与验收](docs/ACCEPTANCE.md)
- [测试计划](docs/TEST_PLAN.md)
- [本次实测报告](docs/TEST_REPORT.txt)

## GitHub 分支

远程 `v3` 已创建，以现有分支继续开发：`git clone -b v3 https://github.com/One-Piecs/longbridge-hub.git`。不要覆盖 `main`、远程 v3 或现有 tags。

## 首次创建真实行情数据库（开发模式）
无需手动建库。确认行情许可允许本地保留、停止其他同账号 owner，并保留已经配置的 LB_CLIENT_ID。设置独立随机 LB_HUB_TOKEN（至少 16 字符）：

```sh
export LB_HUB_DATA="$HOME/.longbridge-hub-v3"
export LB_HUB_PERSIST=1
export LB_HUB_PERSIST_ALLOWED=1
export LB_HUB_DATA_SCOPE=local-scope
export LB_HUB_HISTORY_REQUESTS=6
export LB_HUB_HISTORY_WINDOW=30s
export LB_HUB_HISTORY_SYMBOLS=3
go run ./live
```

预算值仅为本地示例，不代表官方额度。成功连接后会创建 $LB_HUB_DATA/market.db；不会自动下载历史。用 POST /v3/sync 显式写入，再用 GET /v3/history 查询；详见 docs/API_SPEC.md。未启用持久化时仍走旧开发模式。当前首次启动与 SDK+SQLite 集成测试待 CI，真实落地待联调。

## V3 deployment capability check

Both cache-only and persistent live history handlers expose authenticated GET /v3/capabilities. It reports configured history routes, factor service and explicit sync availability, range limits and unknown provider status. It never reads market rows, invokes the SDK, or exposes the token/scope. GET /health is unauthenticated process liveness only, including hub-cache. A successful capability check does not establish that a factor exists or that a chart has data. Use a pinned factor/snapshot projection for dataset readiness; do not automatically call /v3/sync on a missing cache. The live server without persistence does not expose the history capability route.

### Scope-guarded explicit sync

New clients must check `sync_scope_guard` in `/v3/capabilities` and send `X-Hub-Expected-Scope` with the exact owner-configured opaque scope on POST `/v3/sync`. A supplied mismatch or duplicate header is rejected with 409 before filler admission. Omission remains supported for older explicit callers. This is a local identity precondition, not an authorization token. The synthetic wire contract exercises partial page-budget responses, 429 Retry-After and scope rejection without provider calls. Existing request and symbol budgets remain unchanged.

### Read-only sync planning

Authenticated GET `/v3/sync-plan` accepts symbol, period, session, adjustment, from, to and max_age_seconds. Regular raw 1m/1d only, maximum 31 days, no future endpoint. It reads local coverage evidence (not market rows), returns unverified_ranges separately from refresh_pending_ranges, and never changes storage or calls a provider. Recently acquired unknown evidence remains unverified while being excluded from a refresh plan under the chosen age policy. Plans are advisory samples, not quota reservations or trading-calendar gap proofs. The sync engine still replans independently before acquisition.

### Development and release runner policy

V3 development push and PR verification uses Linux and Windows native runners; SDK compile remains Linux. Native macOS is release-only: dispatch the V3 development CI workflow on the exact prospective release ref with `release_validation=true` and require the native macOS release validation job plus the ordinary required jobs to pass before publishing. This release preflight runs unified root module vet/tests/race checks and native executable builds. Future release automation must depend on that same-source validation; this development branch does not yet contain a general publisher. Existing alpha.1 release workflow/tag and Darwin/arm64 release packaging are unchanged. Do not dispatch release validation during normal development.

### Online factor registration

See [factor authority audit and online registration](docs/V3_FACTOR_AUTHORITY_AUDIT.md). Live persistent Hub supports optional, separately authenticated owner submission of trusted FactorSet bytes while retaining the single owner lock. Default factor access remains read-only; the cache-only server does not enable registration. No SDK requests or inferred factor data are involved.

### Unified Linux deployment entry (alpha)

See [V3 Linux deployment](deploy/v3/linux/README.md) for the V3-only `deploy/linux/deploy.sh` entry, trusted prebuilt installation without target Go, offline same-schema upgrade/rollback, and data-preserving retirement. `version` and `serve` are explicit CLI aliases. History budget overrides are optional (defaults 6 requests, 3 new symbols, 30s); retention authorization and scope remain mandatory. No automatic OAuth or production activation in this step.

### Unified Go module

The root module now contains live/runtime and persist; no tracked local
replace directives. From the root use `go test -race ./...`, `go vet ./...`
and `make verify`. `go run ./live` is stock-SDK development only. For
verified deployment executables use `deploy/v3/build-live.py` (temporarily
replaces only the audited external SDK and protocol). Existing CLI and
package paths remain stable during P1; native no-loopback Engine is pending.
