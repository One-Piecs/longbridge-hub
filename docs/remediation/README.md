# Longbridge Hub 整改 Codex 实施包 v1.0

与 `market-data-service-codex-v1.2` 配套，基于固定审查版本 8901898748f66d278f2ef680bc9fc1d8748c13d7；不替换 Hub 仓库，不包含业务实现。

建议并列工作区：
```
workspace/
  longbridge-hub/                 # 已有源码
  market-data-service/            # v1.2 开发工程
  longbridge-hub-remediation-codex-v1.0/ # 本包
```
在 Hub 根目录保留现有 AGENTS.md，合并本包 AGENTS.md，并将本包完整放在 `docs/remediation/`（保留相对路径）。无需把模板配置直接投入生产。启动 Codex，复制 `CODEX_PROMPT.md`。若没有 MDS 源码，使用本包随附的 v1.2 参考契约开发 Mock，不伪造真实联调。

| 文件 | 用途 |
|---|---|
| AGENTS.md | 强制规则与开发门禁 |
| DESIGN.md | 修复架构、关键算法、并发与故障恢复 |
| TASKS.md | R0–R5 与 H01–H15 逐项任务 |
| PROTOCOL.md | Legacy / Reliable v1、历史接口、JSON Schema |
| TESTS.md | 已有回归、T01–T16 验收、测试命令 |
| FAULT_INJECTION.md | J01–J24 故障注入与断言 |
| INTEGRATION.md | MDS V1.2 责任边界、F01–F22 映射、五类门禁 |
| configs/remediation.example.yaml | 拟议配置，不是现有配置格式 |
| tests/fixtures/ | 合成协议样例及 JSON Schema |
| scripts/validate_package.py | 可执行静态一致性、示例语义检查 |
| docs/reference/ | 原始报告及 MDS v1.2 契约原文 |
| docs/evidence-template.md | 实测记录模板 |
| docs/package-validation.md | 本次打包检查结果 |

顺序：R0 契约探测 → R1 合成与时段 → R2 可靠传输/恢复 → R3 历史/日历 → R4 限流/回归 → R5 双方联调。R3 的日历抽象可提前实现；历史-only 走独立 G-H，不等待 G-R。原报告估算 13–22 人日，未重新测算，和 MDS 工作量有重叠。
