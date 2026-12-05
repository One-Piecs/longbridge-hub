# Codex 启动指令

在现有 longbridge-hub 仓库根目录工作。先读取 docs/remediation/AGENTS.md（与仓库现有规则合并）、DESIGN.md、TASKS.md、PROTOCOL.md、TESTS.md、FAULT_INJECTION.md、INTEGRATION.md 和 docs/reference 原审查报告及 MDS V1.2 契约。检查实际 HEAD 与 8901898748f66d278f2ef680bc9fc1d8748c13d7 的差异，不覆盖现有修改。

从 R0 开始，逐项核验 H01–H15，先补失败复现测试，再最小修改；已修复项提供源码和实际测试证据。保留单上游连接、纯 Go、旧协议、引用计数、symbol lane 和取消回滚。不得引入 DuckDB 或修改相邻 market-data-service 仓库。Reliable 协议具体协商方案先与 MDS V1.2 核对并冻结；真实账户调用必须显式授权，未授权用 Mock 开发并标记真实门禁 BLOCKED。

每阶段实际运行测试、race（环境支持时）、vet 和纯 Go 构建，更新 TASKS.md 和证据记录。不要伪造测试通过、性能或权限；不一次性重构整个仓库，不擅自 commit/push/release。完成 R0 后报告证据、实际差异、阻塞和后续实施顺序；按用户授权继续 R1–R5。
