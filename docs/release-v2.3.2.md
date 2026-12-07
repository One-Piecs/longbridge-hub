# v2.3.2 发布记录

- 版本：`v2.3.2`（tag `v2.3.2` → `6949286`）
- 增量：epoch 变化后自动重建蜡烛序列；`health.candleInvalidations` 归因；行级/单根歧义不再停序列
- 构建：`make release`（五平台，`CGO_ENABLED=0`；`dist/` 被 gitignore，校验和记录于此）

## 校验和（SHA256）

```
bf17c29631215289b7dd9b8f3eb8bbf522c132a093bde1dd0348e8acd845e468  longbridge-hub-darwin-amd64
622a95a70c3a03398bfb22adb499e03140479a445d100aa1b97ac53dfcc4f9b9  longbridge-hub-darwin-arm64
c4c0faf6977e6b7a16aabfd7a7de96532340dff5d8a87bd06530b0810314cf47  longbridge-hub-linux-amd64
db7454d8152bb51eceea9ebb7c954fef142ff634c033accf7ce75c04b99e60a3  longbridge-hub-linux-arm64
fb403163fd39caba421324ee9e5817ac8802c8a7a350acf35058ad801d7f2ded  longbridge-hub-windows-amd64.exe
```

生成命令：`make release` → `cat dist/SHA256SUMS`

## 部署状态

| 位置 | 版本 | 状态 |
|---|---|---|
| 本机（darwin/arm64） | `v2.3.2 (6949286)` | 已部署，`/health` ok / connected / `dirty=0` |
| JP（linux/arm64） | `v2.3.1 (aaf4f86)` | **未升级**（按用户指示暂停远端部署） |

## JP 未升级的原因

本次二进制传输连续失败：

- `shellrs upload`：4 次均 `[transfer_failed] 连接中断，传输进度已保留`（11MB 与 gzip 后 4.3MB 都一样）
- `gh release upload`：3 次均超时（`HTTP 408: Upload body timed out`），其中一个资产卡住导致 release 停在 Draft
- JP 上没有 Go 工具链（`command -v go` 为空），无法在机器上 `make build`；其仓库 checkout 停在 `5a86c3c`

处置：删除空的 Draft release（避免出现"有版本无产物"的假象），**保留 tag `v2.3.2`**；JP 继续跑 `v2.3.1`（功能上只缺 epoch 自动重建，其余一致）。

补做方式（链路恢复后任选其一）：

```sh
# A. 本机上传（会断点续传）
shellrs upload T8AEYRIUIQu8mGwm /tmp/lb-epoch /home/bingo/stock/longbridge-hub/bin/longbridge-hub.new
# 然后在 JP 上：chmod +x → 备份 → mv → systemctl --user restart longbridge-hub

# B. 先发布 GitHub release，让 JP 直接拉
gh release create v2.3.2 dist/longbridge-hub-* dist/SHA256SUMS --notes-file /tmp/v2.3.2-notes.md
# 然后在 JP 上 curl -LO 对应资产后替换
```
