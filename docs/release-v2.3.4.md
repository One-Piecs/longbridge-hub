# v2.3.4 — reliable-v1 帧序号连续性

发布提交 `a3d8c7c`（tag `v2.3.4`），前一版 `v2.3.3`（`e5d52b1`）。

## 问题

OpenBar 以 `protocol=reliable-v1` 订阅 SOXL.US 1m 后收到 capabilities、快照和暂定 K 线，
但序号会跳跃（例如 3 → 5），客户端按协议判定不连续并断开、反复重连。

根因在发送端，编号之后队列还会改动帧：

1. `hub/reliable.go` 先分配 connection-scoped `sequence`，再把帧按**原始 class** 交给
   `gorillaOutboundConn`；provisional 帧按 `type|symbol|period|channel` 合并时**替换**
   已入队的帧，被替换帧的号码就从线上消失。
2. control 帧走独立队列并被**优先发送**，gap / error 可能排在序号更小的 K 线之前。
3. 编号与入队不在同一临界区，并发发送时线上顺序与序号顺序不保证一致。

## 修复

- 所有已编号帧统一以 `outboundReliable` 入队，走**同一条 FIFO**，禁止合并。
- 编号 + 入队在同一把锁（`sendMu`）内完成，线上顺序恒等于序号顺序。
- keepalive（ping/pong）不占号；非 JSON 对象帧原样转发（无法承载信封）。
- 入队失败以 **1011** 关闭连接（`reliable send failed`），不让空洞流到客户端；
  序号耗尽仍关闭（`reliable sequence exhausted`）。
- `Close` 只置位并转发，不参与 `sendMu`，无死锁路径；关闭后再发送直接报错且不消耗号。
- 客户端校验**未放宽**：服务端与客户端契约都没有新增序号容错。

legacy 客户端不受影响：wrapper 只在 `protocol=reliable-v1` 时安装，provisional 合并对
legacy 保持原样（`TestProvisionalFramesCoalesceInSendQueue` 仍通过）。

### 代价（已知）

已编号帧不再合并，reliable 连接的发送队列比 legacy 更容易堆满
（`wsSendQueueDepth=256` / `maxBufferedBytes=1MiB`）。堆满时的行为是**关闭 + 明确原因**，
不是静默丢帧；实测 120s 内 2455 帧无丢弃。

## 测试

`make verify` exit 0：gofmt、`go mod verify`、`go vet`、`go test -race`（全量）、
五目标 CGO=0 构建、`git diff --check`。`go test ./hub` **363 项通过**（v2.3.3 时 359 项）。

`hub/openbar_reliable_order_test.go` 共 6 项测试，其中 4 项为本次审查新增；这 4 项与
工作区原有的 2 项一样，都在**未应用修复时失败**（已逐项回退验证）：

| 测试 | 覆盖 |
| --- | --- |
| `TestReliableWireOrderAndNoCoalescing` | 同身份 provisional 帧不得合并；线上顺序 = 序号 |
| `TestReliableConcurrentWireOrder` | 100 并发发送，序号 1..100 无空洞 |
| `TestReliableGapKeepsFIFOOrder` | gap（control class）仍按序号 FIFO，不被优先插队 |
| `TestReliableQueueFullClosesInsteadOfSkipping` | 入队失败 → 关闭并给原因；已交付帧序号连续 |
| `TestReliableSendAfterCloseDoesNotConsumeSequence` | 关闭后发送报错且不推进序号 |
| `TestReliablePingPongDoNotConsumeSequence` | keepalive 不带信封、不占号 |

## 本地实盘验证（2026-12-08 00:10–00:13 CST，RTH 盘中）

运行版本：`longbridge-hub v2.3.4 (commit=a3d8c7c)`，launchd `com.longbridge-hub` 重启后
`/health` = `ok` / `upstream=connected` / `epoch=1`。

```
capabilities: seq=1 protocol=reliable-v1 hubCommit=a3d8c7c scope=connection conn=c3a8f55d… epoch=f9102a65dc002d35-1
frames: [ack=1 candlestick=2452 candlesticks_snapshot=1]
identity: conn=c3a8f55d… epoch=f9102a65dc002d35-1  mismatches=0
sequence: last=2455 holes=0 reorder=0
candles: provisional=2452 confirmed=0
PASS sequence contiguous, identity stable, no reconnect
```

- 单连接持续 120s、2455 帧，**0 空洞、0 乱序**，`connectionId`/`streamEpoch` 全程不变，未发生重连。
- 该窗口全部为 provisional 行；**`isConfirmed=true` 表示上游确认，不等于已通过历史数据核验**，
  CONFIRMED 仍需要在 RTH 完整交易日后走 `scripts/post-open-check.sh` 的历史核验。
- legacy 对照：`ws://…/v1/stream` 187 帧，**0 帧**带 reliable 信封。
- `/health` 未出现 `downstreamDroppedCount` / `downstreamOverflowCount`（`omitzero` → 均为 0）。

## 部署状态

- 本地 macOS：**已部署 v2.3.4**（`~/.local/bin/longbridge-hub`，sha256 `c95c85b921aa1ef880685ac26580ab097600a7a0b642141ce2c1f31ceed53576`，darwin/arm64）。
- JP 服务器：**未部署**，仍是 v2.3.1（二进制传输此前 `shellrs upload` / `gh release upload` 连续失败）。

## 回滚

```sh
install -m 0755 ~/.local/bin/longbridge-hub.bak-<ts> ~/.local/bin/longbridge-hub
launchctl kickstart -k gui/$(id -u)/com.longbridge-hub
```
