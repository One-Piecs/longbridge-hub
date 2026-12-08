# 开发路线、任务与发布门槛

状态定义：DONE=有本地实际证据；SOURCE=已编写但真实依赖/运行未验证；TODO=设计待实现。P0 未完成不得宣称可替换 V2。

| 阶段 | 优先级 | 任务 / 验收 | 当前 |
|---|---|---|---|
| 0 | P0 | Clean-room Core、规范化、基础引用计数、有限队列、HTTP/SSE、根模块 Go test/race/vet | DONE（基础） |
| 1 | P0 | SQLite schema、版本及 outbox、持久化读取、真实 Go 驱动、原子回滚/重启 | DONE（基础，本地 macOS arm64 真实 modernc 驱动；CI 三平台、崩溃点注入、磁盘满未验） |
| 2 | P0 | SDK v0.31.0 编译、OAuth、真实 quote/history、权限 profile | SOURCE（SDK 已编译；2026-12-08 一次真实 OAuth 首次授权及 US/HK/CN quote + 日K 只读冒烟通过；token 刷新、权限 profile、推送订阅未验） |
| 3 | P0 | Owner lock、epoch、重连、Desired/Actual、多频道、订阅恢复 | SOURCE（Owner 进程锁：本机跨进程互斥与崩溃释放已测，Windows/Linux 仅交叉编译；Hub Reconcile/Supervise 离线 fake 已测，真实 SDK 重复订阅幂等、推送、退订重订已验（2026-12-08）；未做真实断线重连、ACK 对账、多频道、容量压力）|
| 4 | P0 | US/HK/CN 日历、DST/半日/午休/夜盘、权限和复权版本 | SOURCE（`calendar` 包：2026 年供应商快照，午休、DST、节假日、半日、越界均有测试，美股/港股/A股；半日收盘时间、夜盘交易日归属、2027 年及以后覆盖、复权版本、权限、A股 14:57-15:00 集合竞价未做） |
| 5 | P0 | L1、Coverage、Singleflight、优先调度、历史分页/额度/增量 | SOURCE（23c2dd6 三平台/SDK CI 7/7 通过；新增显式版本的只读 audit HTTP 与内置 2026 快照，核心 race×20/vet 通过；最新 CI 待验；官方额度、实时全局调度、完整覆盖权威证据未完成） |
| 6 | P0 | 逐笔聚合、权威确认、缺口修复与修订通知 | SOURCE（Schema v4 repair queue/runner/read-only diagnostics CI 7/7 通过；真实逐笔接线、自动修复调度、权威确认与持久化通知仍未完成） |
| 7 | P0 | DB UUID、精确 snapshot cursor、outbox retention、WS resume、V2 兼容 | SOURCE（WS 服务端/消费端 CI 通过；新增显式 cache-v3 V2-shaped date subset，核心测试通过；完整 CI 待验；非 V2 drop-in，自动 retention、多 Dataset WS 未完成） |
| 8 | P0 | 外置/内嵌 Go Core 统一、OpenBar Chan/Wave/Pine 因果性、数据修正与离线 | SOURCE（445dcbe 研究归档与 pinned capture CI 通过；新增 forward 1m display export、跨仓库合成 fixture，本地 race×20/vet 通过；CLI 完整 CI 待验；实际 OpenBar 接入、真实因子权威、分析状态重放未完成） |
| 9 | P0 | 故障注入、保留预算、备份/恢复、ACL、跨平台实机、许可 | TODO |
| 10 | P1 | 监控、预加载、自选扫描、管理 Dashboard | TODO |
| 11 | P2 | Parquet/DuckDB、其他 provider | TODO |

## 发布门槛
实际测试记录包含 commit、机器、系统、SDK、依赖版本、日历版本、数据许可、样本 checksum。目标：同账号单 Owner，实际权限下接近订阅上限不超配；缓存首屏 P95 目标 <50ms（需定义设备/样本）；无无界队列、关键事件无静默丢失、回测无未来数据。监控 p50/p95/p99、RSS、磁盘、WAL、队列、恢复时长。真实 US/HK/CN quote+history+session smoke 至少一次且权限符合；无许可不采集。所有 P0、race/vet、CI、跨平台实机验收通过才发 v3.0.0。先用预发行版本；不要移动 main 或原 tags。

## Git 交付方式
原 repo `One-Piecs/longbridge-hub`，基线 7b47453965067295586955a18c0b030d4fa12be1；远程 `v3` 已创建，保留父提交、MIT。以现有 v3 为基础继续开发，禁止强制推送、修改 main 或原 tags。历史迁移脚本仅供新副本使用，不得覆盖远程 v3。

Phase 8 additional acceptance: exact archived timeline audit and offline plan command implemented, core race x20/vet PASS; real SQLite CLI integration pending CI. Full OpenBar graphical/Pine integration CI not available at latest check; do not mark accepted. No historical signal replay or automatic live feed adoption.
