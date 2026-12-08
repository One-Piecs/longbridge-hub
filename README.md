# Longbridge Hub V3 — 完整开发包 / development baseline

独立重写的只读 Go 行情网关初始实现，不依赖旧版 Hub 内部代码。此包包含源码、持久化初始实现、完整设计、路线和验收规范；不是可替换 V2 的生产版本。

## 运行离线演示
需要 Go 1.23+。演示行情为合成数据，明确标识 `quality=demo`、`source=synthetic-demo`，不得用于实际研究或交易。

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

## 官方 SDK 适配器（已编译，未联调）
`live/` 为独立模块，依赖官方 SDK v0.31.0，需要 Go 1.24+。已在 go1.27.4 darwin/arm64 编译、vet 并通过 `-race` 单元测试；OAuth 与真实行情未验证。不要将这个适配器当作已经可用于生产的实现。

```sh
cd live
go build .
LB_CLIENT_ID=your_registered_oauth_client_id LB_HUB_TOKEN=your_random_token go run .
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

参见 `docs/DESIGN.md`。

## SQLite 持久化开发验证（独立模块）

`storage/` 基础模型与 database/sql Store、`persist/` 的 modernc.org/sqlite v1.34.5 真实驱动集成测试已通过本地 `go test -race`（macOS arm64）。SQLite schema、提交级快照、版本及事件 outbox。`coverage_ranges` 预留，不声称覆盖完整。

```sh
cd persist
go test -race ./...
go run ./cmd/hub-cache-demo -db ./data/demo.db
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

基线 `7b47453965067295586955a18c0b030d4fa12be1`，目标 `v3`。GitHub 当前连接返回 HTTP 403（create_tree / create_branch），未提交远程。请在有写权限的环境执行：

```sh
bash scripts/prepare-v3.sh /path/to/new/checkout
cd /path/to/new/checkout
go test -race ./...
(cd persist && go mod tidy && go test -race ./...)
(cd live && go mod tidy && go test ./... && go build .)
git add -A
git diff --cached --stat
git commit -m "feat(v3): clean-room market data development baseline"
git push -u origin v3
```

脚本只建立全新的本地 clone 与 v3 工作树，不自动推送、不改 main。CI workflow 在 `.github/workflows/v3-ci.yml`，尚未在 GitHub 上运行；`persist/` 和 `live/` 的 go.sum 已提交。
