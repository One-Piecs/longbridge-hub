# `/v1/stream` 客户端示例与速查

可直接运行的示例：

- Go：`docs/examples/stream_client_go/main.go`（随 `go build ./...` 一起编译，不会烂）
- Python：`docs/examples/stream_client.py`（`pip install websockets`）

```sh
export LB_HUB_API_TOKEN=...            # 不要放进 URL

# legacy（默认，旧客户端行为不变）
go run ./docs/examples/stream_client_go
python3 docs/examples/stream_client.py

# reliable v1
go run ./docs/examples/stream_client_go -reliable
python3 docs/examples/stream_client.py --reliable
```

## 连接

| 项 | 值 |
|---|---|
| legacy | `ws://127.0.0.1:44130/v1/stream` |
| reliable v1 | `ws://127.0.0.1:44130/v1/stream?protocol=reliable-v1` |
| 鉴权 | `Authorization: Bearer <LB_HUB_API_TOKEN>`（**不放 URL**） |
| 未知协议 | HTTP 400（fail closed，不静默降级） |
| 订阅 | `{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"all"}` |

`session` 取 `all` 或 `intraday`：**夜盘（21:00–04:00 ET）的 bar 只发给 `session=all`**。用 `intraday` 时在夜盘期间只会拿到最后一根 RTH 快照，属预期。

## 帧序列

| 模式 | 首帧 | 订阅响应 | 之后 |
|---|---|---|---|
| legacy | `welcome` | `ack` → `candlesticks_snapshot`（裸 candlestick 数组） | `candlestick` |
| reliable | `capabilities`（`sequence="1"`） | `ack` → `candlesticks_snapshot`（行包装 + `watermark`） | `candlestick` |

reliable 每帧都带 `connectionId` / `streamEpoch` / `sequence`（十进制字符串，每连接从 `"1"` 连续递增，**ping/pong 不占号**）。

## 语义要点

- **`watermark` = 该快照帧自身的 `sequence`**：表示"截至这个发布屏障，该 series 已纳入快照"，不表示其他 series 也被包含。
- **可靠快照的行是包装对象**：`candlestick` / `isConfirmed` / `revision` / `observedAt`（未知为 `null`）/ `quality` / `finalKnown`。`finalKnown=false` 时 `isConfirmed` 必为 false。
- **`ambiguous: true` 的行**：同一秒内的价格顺序无法确定。它仍是有效行（不进任何 OHLCV 聚合），但**不要**当成"整段需要重拉"的信号。
- **`gap` 帧才是重拉信号**：`reason` + `affectedSymbols` + `rangeKnown`，可定界时 `start`/`end` 为 UTC 半开区间 RFC3339；`rangeKnown=false` 时不要猜区间。
- **上游重连**（reliable）：`upstream_reconnected`（含新 `epoch`）→ `gap(reason=transport_epoch_changed)` → **1011 关闭**。必须重连，不要试图续接旧序号；新连接的 `sequence` 从 `"1"` 重新开始。
- **恢复**：`READY` 时收到 `subscription_recovered`（含 `epoch` 与 `symbols`）。它只声明**传输**恢复，不代表历史已补齐。

## 排错

| 现象 | 含义 / 处理 |
|---|---|
| HTTP 401 | token 缺失或错误（走 header，不要拼 URL） |
| HTTP 400 | `protocol` 值不受支持，只接受 `reliable-v1` |
| 1011 关闭 | 上游 epoch 变化（先收 `upstream_reconnected` + `gap`）或服务重启：重连 |
| 1013 关闭 | 客户端太慢（发送队列/命令队列超限）或命令队列字节超预算：读得更快、少并发下命令 |
| 收到 `error{CANDLE_AMBIGUOUS}` | legacy 路径的失效通知，需要重新订阅并对账 |
| 夜盘期间没有新 bar | `session=intraday` 订阅者本就收不到夜盘行；换 `session=all` |
| `snapshot` 行数少于预期 | 看 `metadata`/`truncated`/`atCap`；空页不判完整 |
