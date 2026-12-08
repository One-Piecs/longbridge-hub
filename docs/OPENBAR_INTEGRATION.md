# OpenBar 集成设计

保留上游 market.Feed、MyGo、Pine runtime。Hub 负责行情事实与持久化；OpenBar 负责分析状态、用户绘图、策略回测、提醒。外置 HTTP/WS 和内嵌 Go API 共用 Core；内嵌不自启 HTTP 回环。外置优先的前提是显式 Owner 配置，连接失效不自动创建第二个同账号上游会话。上游原有 Yahoo/腾讯/东方财富/Binance 仍可独立使用，回落需切换 dataset，严禁拼接异口径 K 线。

AnalysisContext 必含 symbol、period、session、adjustment、source、scope/basis、calendar version、dataset commit、AsOf、replay ID、算法/配置版本。Quote 更新只更新现价；形成柱可预览；确认柱驱动 Chan/Wave/Pine 已确认结果；revision 重算受影响区间，旧冻结快照保留；gap 暂停依赖缺口区间的信号；权限/新鲜度影响实时提醒，离线历史可继续研究。Native、Pine、Replay 在相同上下文下共享引擎，不能未来函数。OpenBar 只保留必要内存和分析缓存，不复制整个 Hub DB。

迁移：先在独立 OpenBar feature branch 接入 V3 Go/HTTP 协议；契约测试 V2 功能、比较实际 US/HK/CN 历史、盘中和扩展时段；确认权限、版本、日历、回放一致性后才切换默认。不修改原 OpenBar 仓库。本包不包含 OpenBar 代码改动。

For external V3 clients, use /v3/snapshot for all pages of one pinned research state, then /v3/revisions, /v3/revision-stream or native /v3/revision-ws with its event_cursor. The WS client must apply each page idempotently, durably save cursor before echoing ACK, handle expiry/identity mismatch by full required snapshot replacement, and discard callbacks from previous connection instances. One dataset per connection; no default automatic fallback to another upstream owner. This is a transport contract only; OpenBar adapter and consumer persistence remain pending.
