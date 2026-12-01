# longbridge-hub

基于 Go 编写的 **Longbridge OpenAPI 独立行情网关**，支持 **美股（`.US`，含盘前/盘中/盘后/夜盘）**、**港股（`.HK`）** 与 **A 股（`.SH` / `.SZ`）**。

项目直接基于 `github.com/longbridge/openapi-protocol/go`、`github.com/longbridge/openapi-protobufs/gen/go` 与 `github.com/longbridge/openapi-go/oauth` 构建为纯 Go（`CGO_ENABLED=0`）单文件静态二进制，**严格只读（绝不初始化 `TradeContext` 或任何交易/账户接口）**。网关内部维护唯一一条长桥上游 WebSocket 连接，通过 HTTP 与 WebSocket 向多个本地或内网客户端（`trend-workbench`、`stock-watch`、桌面端、脚本等）扇出实时报价、合成 K 线、盘口深度、逐笔成交与经纪席位队列。

---

## 核心特性

- **零依赖单文件分发**：`CGO_ENABLED=0` 静态交叉编译（内置 `time/tzdata` 时区库），开箱即用于 Linux（`arm64` / `amd64`）、macOS（`arm64` / `amd64`）与 Windows（`amd64`）。
- **单上游 WebSocket 复用**：自动管理最多 480 个活跃订阅标的（低于长桥单连接 500 标的上限），支持断线自动重连与重订阅恢复。
- **美 / 港 / A 三市场代码规范化**：
  - `.US`：默认 `session=all`（覆盖盘前 / 盘中 / 盘后 / 夜盘）。
  - `.HK`：自动去除数字前导零（如 `00700.HK` → `700.HK`），支持港股经纪席位队列（`brokers`）。
  - `.SH` / `.SZ`：校验 6 位沪深 A 股代码。
- **实时 K 线合成引擎**：对齐长桥官方 SDK 合成逻辑（支持美/港/A 股交易时段、半日市、尾盘集合竞价窗口、美股/港股 `tradeType` 过滤以及 `realtime` / `confirmed` 两种推送模式），用于 `subscribe_candlesticks` 与 `/v1/kline` 缓存直出。
- **请求合并与微批处理**：
  - `Singleflight`：对并发同参数的 `/v1/kline`、`/v1/kline/history`、`/v1/depth`、`/v1/trades`、`/v1/intraday`、`/v1/calc-indexes`、`/v1/trading-session`、`/v1/trading-days` 请求去重。
  - `SymbolBatcher`：将 40ms 窗口内并发到达的 `/v1/quote` 与 `/v1/static` 请求自动合并为单次批量上游查询（单批最多 500 个标的）。
- **优先级令牌桶限流**：默认 `6 req/s`、突发 `6`、最大并发 `3`；交互/订阅等 `high` 优先级优先于后台采集（`X-Priority: low` 或 `?priority=low`），遇到上游 `301606` 自动指数退避。
- **历史额度错误隔离**：当 `/v1/kline/history` 触发上游 `301607 (limit:0)` 时自动开启 6 小时历史护栏，不影响实时 `/v1/quote`、`/v1/kline` 与 `/v1/stream`。
- **缺省鉴权降级启动**：未完成 OAuth 登录时服务可正常启动，`/health` 返回 `status: "auth_required"` 提示授权。
- **SOCKS5 代理与国内节点**：支持通过 `LB_HUB_SOCKS5_PROXY` 与 `LB_HUB_REGION=cn` 将上游请求路由至大陆出口节点，获取 A 股 LV1 实时行情（含 5 档盘口）及港股 LV2 十档行情。

---

## HTTP 与 WebSocket 接口

当配置了 `LB_HUB_API_TOKEN` 时，所有 `/v1/*` HTTP 接口需携带请求头 `Authorization: Bearer <LB_HUB_API_TOKEN>`；`/v1/stream` 支持 `Authorization: Bearer <token>` 请求头或 `?token=<token>` 查询参数。

| 接口 | 说明 |
| --- | --- |
| `GET /health` | 服务健康状态（`ok` / `auth_required` / `error`）、限流统计、订阅统计与缓存命中率 |
| `GET /v1/meta` | 上游账号 `memberId`、`quoteLevel` 及已激活行情包列表 |
| `GET /v1/quote?symbols=AAPL.US,700.HK,600519.SH` | 实时报价（优先命中 WS 快照缓存，否则 40ms 微批回源） |
| `GET /v1/static?symbols=AAPL.US,700.HK,600519.SH` | 标的基础静态信息（24 小时缓存 + 微批合并） |
| `GET /v1/kline?symbol=AAPL.US&period=1m&count=800&adjust=none&session=all` | K 线数据（已订阅周期直接命中内存环形缓冲，否则 Singleflight + 短缓存） |
| `GET /v1/kline/history?symbol=700.HK&period=1d&mode=date&start=2026-01-01&end=2026-11-25` | 历史 K 线（支持 `mode=date` 按日期区间，或 `mode=offset` 按偏移量） |
| `GET /v1/depth?symbol=700.HK` | 买卖盘口深度 |
| `GET /v1/trades?symbol=AAPL.US&count=50` | 最近逐笔成交 |
| `GET /v1/intraday?symbol=700.HK&session=intraday` | 分时走势数据 |
| `GET /v1/calc-indexes?symbols=700.HK,600519.SH` | 估值与衍生指标（PE/PB/换手率等） |
| `GET /v1/trading-session` | 各市场交易时段表 |
| `GET /v1/trading-days?market=HK&begin=2026-11-01&end=2026-11-30` | 市场交易日历 |
| `WS /v1/stream` | 双向 JSON WebSocket 实时推流 |

### WebSocket 协议（`/v1/stream`）

客户端上行消息：
- `{"action":"ping"}`
- `{"action":"subscribe","symbols":["AAPL.US","700.HK","600519.SH"],"channels":["quote"]}`（`channels` 可选 `quote`、`depth`、`trades`、`brokers`）
- `{"action":"unsubscribe","symbols":["700.HK"],"channels":["quote"]}`
- `{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}`
- `{"action":"unsubscribe_candlesticks","symbol":"AAPL.US","period":"1m"}`

服务端下行事件：`welcome`、`ack`、`quote_snapshot`、`quote`、`candlesticks_snapshot`、`candlestick`、`depth`、`trades`、`brokers`、`pong`、`error`。

---

## 构建与跨平台打包

```bash
make build          # 编译当前平台的 ./bin/longbridge-hub
make test           # 运行 go test -race -count=1 ./...
make vet            # 运行 go vet ./...
make release        # 交叉编译全平台静态二进制至 dist/ 并生成 SHA256SUMS
```

命令行用法：

```bash
./bin/longbridge-hub serve [--env-file ~/.config/longbridge-hub/hub.env]
./bin/longbridge-hub auth  [--env-file ~/.config/longbridge-hub/hub.env]
./bin/longbridge-hub version
```

---

## 认证与代理配置

完整环境变量模板见 [deploy/linux/hub.env.example](deploy/linux/hub.env.example)。

### 方式 A：OAuth 2.0（推荐）

Token 缓存在 `~/.longbridge/openapi/tokens/<client_id>`（Windows 下为 `%USERPROFILE%\.longbridge\openapi\tokens\<client_id>`），客户端元数据缓存在 `~/.config/longbridge-hub/oauth.json`（与官方 Longbridge OpenAPI OAuth 完全兼容）。

```bash
./bin/longbridge-hub auth
```

若在无浏览器的远程 Linux 服务器上授权，可从本地电脑通过 SSH 转发回调端口（默认 `60355`）：

```bash
ssh -L 60355:127.0.0.1:60355 user@server
# 在 SSH 会话中执行：
./bin/longbridge-hub auth
# 浏览器完成授权后重启服务生效：
systemctl --user restart longbridge-hub.service
```

### 方式 B：传统 API Key

在配置文件中设置 `LB_HUB_AUTH_MODE=apikey`，并填写 `LONGBRIDGE_APP_KEY`、`LONGBRIDGE_APP_SECRET` 与 `LONGBRIDGE_ACCESS_TOKEN`。

### 可选：上游 SOCKS5 代理与国内节点（获取 A 股实时行情）

长桥按**连接出口 IP 所在地域**判定 A 股实时权限（中国大陆 IP 开放 A 股 LV1 实时行情及 5 档盘口；海外 IP 降级为 15 分钟延迟 `CN_Basic`）。

- **本机位于中国大陆（如本地 Mac / Windows / 国内云主机）**：无需代理，建议配置 `LB_HUB_REGION=cn` 直连国内节点：
  ```ini
  LB_HUB_REGION=cn
  ```
- **海外服务器通过大陆 SOCKS5 节点出口**：需同时配置 `LB_HUB_REGION=cn`（使用 `*.longbridge.cn` 域名）与 `LB_HUB_SOCKS5_PROXY`：
  ```ini
  LB_HUB_REGION=cn
  LB_HUB_SOCKS5_PROXY=socks5://100.x.x.x:1080
  ```
  - 支持 `socks5://`、`socks5h://`、`http://`、`https://`（裸 `host:port` 默认按 `socks5://` 处理，且 SOCKS5 默认在代理端解析域名）。
  - 支持带认证格式 `socks5://user:pass@host:port`，启动日志会自动对密码脱敏。

---

## 各平台部署手册

### 1. Linux（`systemd --user`）

#### 使用预编译静态二进制部署（目标机无需安装 Go）

```bash
./scripts/build-release.sh
scp dist/longbridge-hub-linux-arm64 user@server:/tmp/
ssh user@server 'cd ~/stock/longbridge-hub && ./deploy/linux/deploy.sh --binary /tmp/longbridge-hub-linux-arm64 --update-service && rm -f /tmp/longbridge-hub-linux-arm64'
```

#### 在目标 Linux 主机直接从源码构建部署（需已安装 Go）

```bash
./deploy/linux/deploy.sh --update-service
```

- 配置文件默认位于 `~/.config/longbridge-hub/hub.env`（首次部署自动生成随机 `LB_HUB_API_TOKEN` 并自动探测 Tailscale IP）。
- 服务管理：`systemctl --user status|restart|stop longbridge-hub.service`，日志查看：`journalctl --user -u longbridge-hub.service -f`。

### 2. macOS（`launchd` 常驻与开机自启）

```bash
./deploy/macos/deploy.sh --update-service
# 或使用预编译二进制：
./deploy/macos/deploy.sh --binary dist/longbridge-hub-darwin-arm64 --update-service
```

完整说明见 **[macOS 部署手册](deploy/macos/README.md)**。

### 3. Windows（后台常驻与开机自启）

```powershell
.\deploy\windows\deploy.ps1 -UpdateTask
# 或使用预编译二进制：
.\deploy\windows\deploy.ps1 -Binary .\dist\longbridge-hub-windows-amd64.exe -UpdateTask
```

完整说明见 **[Windows 部署手册](deploy/windows/README.md)**。
