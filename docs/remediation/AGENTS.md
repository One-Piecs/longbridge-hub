# Longbridge Hub 整改代理执行规范 · v1.0

适用于现有 `One-Piecs/longbridge-hub` 仓库；基线审查 commit `8901898748f66d278f2ef680bc9fc1d8748c13d7`。本包不是新 Hub 项目，不包含已实现的修复。MDS 对接版本 v1.2。

## 执行顺序与门禁
1. 阅读 DESIGN.md、TASKS.md、PROTOCOL.md、TESTS.md、FAULT_INJECTION.md、INTEGRATION.md 以及 docs/reference。若仓库已有 AGENTS.md，人工合并规则，不覆盖原有安全约束；冲突显式记录。
2. R0：记录实际 HEAD、工作区状态、Go/SDK/protobuf 版本、构建矩阵；以 `git diff` 核验 H01–H15。保留用户未提交修改；不得 reset、force push、擅自发布。分支创建需遵循用户已有工作流。
3. 逐项复现测试 → 最小修改 → 回归 → 更新 TASKS.md 和证据模板。已经修复的项仍需源码和测试证据；未验证标 NOT RUN/BLOCKED，不伪造 PASS。
4. 优先 H01–H11；R3 日历接口可提前供 R1 使用；R4 压力验收前完成 H12–H15。Mock 测试与真实协议/权限验收分开。真实账户操作需显式授权，普通测试禁止外网、禁止主动耗尽额度。
5. 每阶段运行相关单测、`go test ./...`、`go vet ./...`；支持 race 的本机环境执行 `go test -race ./...`（race 需 CGO，不代表生产二进制依赖 CGO）。保持原 CI 的 `CGO_ENABLED=0` 构建矩阵。无法运行记录原因。

## 架构不变量
- 唯一上游 Longbridge quote WS；不得为历史、可靠采集、重连或额度绕行另建上游连接。禁止引入 DuckDB、CGO 生产依赖、持久化量化逻辑；Hub 故障与 MDS 故障相互隔离。
- 保留旧 HTTP/WS 默认协议、字段类型、认证、引用计数、symbol lane、grace generation、取消/失败回滚、订阅限额与单连接复用。新增 reliable-v1 必须显式选择；旧客户端不被强制升级。不得擅自修改 sibling MDS 仓库。
- upstream desired state 与 actual wire state 分开；跨网络调用不得持全局锁。lane 只做顺序，不持 wire semaphore 调用另一个需要同 semaphore 的方法。所有队列/缓冲/重试有界；慢客户端不阻塞健康客户端和 SDK 回调。
- `CONFIRMED` 是合成完成，绝非 `VERIFIED`。不能承诺 exactly-once 或供应商成交完整；无成交证据不制造价格，不以健康检查/ACK/行数/短页证明数据完整。无法证明时标未知/污染并通知 MDS。
- 时间使用 UTC instant，交易日历和业务日期用市场时区；Unix 秒 candle.time 与毫秒 historyUnsupportedUntil 严格区分。observedAt 是真实观察/生成时间；不可伪造历史可用时间。
- Reliable 能力缺失、epoch/sequence 异常、重订阅失败、快照切点不明均 fail closed；不得静默降级。丢失范围不明时保守扩大，不猜测。
- 不记录 token、OTP、个人账户信息或完整敏感 payload；不把权限探测结果写入公开仓库。限制管理接口、请求大小、连接数；保留已有 Bearer 鉴权。

## 定义完成
所有 H 项有状态、当前 commit、文件行号、复现测试、命令、退出码、实测结果/限制；T01–T16 和 J01–J24 有追溯记录。G-H/G-S/G-L/G-R/G-O 由双方共同验收，默认 UNVERIFIED；Hub 单方通过不能开启 MDS Collector 或正式快照。配置模板为拟议参数，不能直接当现有 Hub 配置加载。未获真实数据验收仅可称 Mock/静态验证完成。
