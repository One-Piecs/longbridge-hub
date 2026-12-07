# v2.3.1 发布记录

- 版本：`v2.3.1`（tag `v2.3.1` → `aaf4f86`）
- 增量：`upstream_reconnected` 帧、`subscription_recovered` 增加 `epoch`、可靠控制面帧纳入控制队列
- 构建：`make release`（五平台，`CGO_ENABLED=0`；`dist/` 被 gitignore，校验和记录于此）

## 校验和（SHA256）

```
b221b0661a6cb6f681e3710e0b1a1346176a661006a919263c7fb060b3aca10f  longbridge-hub-darwin-amd64
b080f8c18d873acb35f04c42c4d2d95216e04f35b8c2809e7b48d40e020b1436  longbridge-hub-darwin-arm64
c1823a6d0b01517228ecb1c63c8e4c304fac5e9cbbbbb90dbd42e412b3ee328e  longbridge-hub-linux-amd64
a59c02552793c916c30162b4767c7fe6ca30f72bce9686596ff06f16057a4e21  longbridge-hub-linux-arm64
824d660b771c2d6eb1a2acf0138e0237f0ed4b82a09c17b3b2d5d97097f75c79  longbridge-hub-windows-amd64.exe
```

## 部署记录

| 位置 | 部署前 | 部署后 | 回滚 |
|---|---|---|---|
| 本机（darwin/arm64） | `v2.3.0 (529d9fd)` | `v2.3.1 (aaf4f86)` | `~/.local/bin/longbridge-hub.bak-1378b99` / `.bak-8901898` |
| JP（linux/arm64） | `v2.3.0 (529d9fd)` | `v2.3.1 (aaf4f86)` | `~/stock/longbridge-hub/bin/longbridge-hub.bak-202612071706` |

## JP 上游代理故障（本次处置）

部署后 JP 一直 `DEGRADED`：启动重连连续失败，`connect` 到 SOCKS5 `183.129.146.30:55555` 报 `i/o timeout`。

诊断：

| 检查 | 结果 |
|---|---|
| TCP 到 `183.129.146.30:55555` | 可连通 |
| 经该代理请求 `https://openapi.longbridge.cn/v2/socket/token` | **失败**（`http_code=000`，2.3s） |
| 直连同一地址 | **成功**（`401`，0.29s；401 是未带凭证的预期响应） |

处置：把 `hub.env` 里的 `LB_HUB_SOCKS5_PROXY` 注释掉（备份 `hub.env.bak-proxy-20261207170859`），重启后 `status=ok`、`upstream=connected`、`epoch=1`（首次尝试仍超时，后台重试第 1 次连上）。

结论：代理端口活着但**不转发流量**，直连可用。若该代理是出于合规/落地要求而配置，需恢复 `hub.env.bak-proxy-20261207170859` 并先修好代理；否则保持直连。
