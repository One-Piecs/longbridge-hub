# v2.3.0 发布记录

- 版本：`v2.3.0`（tag 指向 `529d9fd`）
- 构建：`make release`（`dist/` 已在 `.gitignore`，故产物不入库，校验和记录于此）
- 平台：linux/arm64、linux/amd64、darwin/arm64、darwin/amd64、windows/amd64（`CGO_ENABLED=0`）

## 校验和（SHA256）

```
c009b056ac28474cdd287e32d1ac1afc39e37af86e4fa6e8f576f9c3dea24c36  longbridge-hub-darwin-amd64
199b0e625144140ebcbba7a151a525732130d46f002132e53df68d0f2de6fd95  longbridge-hub-darwin-arm64
d99e1caf51976b0757d12485efd4ea62a35f956cfda4c09fb07fa4706da50a19  longbridge-hub-linux-amd64
41fb74385211f4f7a3f3acc2e913809099b129fc14fca7d85cb4e32c06dc6470  longbridge-hub-linux-arm64
f6066692250ced06e5b42ec4d37bcc68169852c2d4c9087a54c22f9abe265f07  longbridge-hub-windows-amd64.exe
```

## 部署记录

| 位置 | 部署前 | 部署后 | 方式 | 回滚 |
|---|---|---|---|---|
| 本机（darwin/arm64） | `v2.2.1-12-g6b4b1a7` | `v2.3.0 (529d9fd)` | `install` → `launchctl kickstart -k gui/501/com.longbridge-hub` | `~/.local/bin/longbridge-hub.bak-1378b99` / `.bak-8901898` |
| JP（linux/arm64, `r.laibas.top`） | `v2.2.1 (5a86c3c)` | `v2.3.0 (529d9fd)` | `shellrs upload` → `mv` → `systemctl --user restart longbridge-hub` | `~/stock/longbridge-hub/bin/longbridge-hub.bak-202612071639` |

## 部署后核对

- 本机：`/health` ok；`usSessionSchedule=235`、`us235Cutover=2026-12-06`、`overnightMode=synthesize`、`dirtyCandleSeriesCount=0`
- JP：`/health` ok；`usSessionSchedule=235`、`overnightMode=quarantine`（JP 的 `hub.env` 未设 `LB_HUB_OVERNIGHT_MODE`，保持默认隔离）；首次启动经 SOCKS5 代理时 `TLS handshake timeout`，后台重试第 1 次即连上（`recovered on retry #1`）
- 已知差异：本机 `synthesize`、JP `quarantine`。若要 JP 也合成夜盘，需在其 `hub.env` 加 `LB_HUB_OVERNIGHT_MODE=synthesize` 并重启。

## 已知未验证项（发布时）

真实 RTH 全天合成与历史对账、21:00 边界合成（已排一次性探针）、半日市 × 夜盘、供应商 301607 阈值、与 market-data-service 的契约冻结。
