# V3 架构决策与需求总纲

目标：私有、本地优先、只读行情数据中心，独立于 OpenBar。V3 重新实现，旧 V2 仅供接口与测试行为参考。源码采用 Go 模块化单体；独立进程与 OpenBar 内嵌共用 Core；同账号由显式配置的唯一 Owner 管理上游行情连接。无交易接口、无 Redis/Kafka/Kubernetes、无自动跨主机主从切换。

```mermaid
flowchart TD
    LB[Longbridge SDK] --> P[Provider / OAuth / Entitlement]
    P --> C[Connection and Subscription]
    C --> N[Normalize / Calendar / Validate]
    N --> R[Repository / Coverage / Reconciliation]
    R --> M[Bounded memory cache]
    R --> S[(SQLite WAL)]
    S --> O[Transactional Outbox]
    O --> API[Go / REST / WebSocket]
    M --> API
    API --> OB[OpenBar / Chan / Wave / Pine]
```

## 不变量
- 未知就明确返回 unknown/null；不同来源、复权、交易时段、权限身份与版本不混接。
- 关键事件与数据变化同事务，已提交后才分发；至少一次投递，客户端幂等。
- 形成中与确认柱分离；日历和权威来源不足时不宣称 confirmed。
- 断线恢复不等于行情完整恢复；完成订阅对账、数据修复后才恢复对应 ready 状态。
- 历史数据按需回源，不抢实时调度预算；不假设所有标的具备相同权限。
- Hub 不实现 Chan/Wave/Pine；只暴露可靠、可版本化的数据上下文。

## 代码现状与目标模块
已交付：hub（接口、订阅初始实现、HTTP/SSE）、storage（schema、版本写入、commit 查询与 outbox）、persist（SQLite driver 接入）、live（SDK draft）、cmd（demo）。后续加入 calendar/session、auth、connection、scheduler、sync、aggregation、reconciliation、coverage、eventbus、transport/ws、client、diagnostics。保持对外接口小而可测试，拆分以行为和瓶颈为依据。

## ADR
1. 官方 SDK 优先；确认能力缺口才引入底层协议。SDK 版本固定、逐版本验收。
2. L1 有界内存；L2 单 SQLite WAL，真正需要时才拆 DB；Parquet 可选。
3. 不直接采用历史报价合成分钟柱；使用供应商权威历史或经验证的逐笔规则。
4. Commit ID 是 DB 内精确快照版本；物理时钟只作诊断与历史观测时间，不能代替提交序列。
5. REST/WS 和内嵌 Go 共享协议语义；V2 适配独立，迁移前验证兼容性。
