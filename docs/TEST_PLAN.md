# 测试计划

根模块 offline Go test/race/vet；persist 单独模块真实 SQLite driver；live 单独模块 SDK 编译（CI 无需真实凭据）。正式集成后统一依赖锁定。确定性模拟 Provider 与虚拟时钟，fixtures 合成优先。基础已测试规范化、订阅复用、容量与慢客户端、数据集隔离、OHLCV 及确认状态验证。另有 Python SQLite schema/事务 smoke（不能替代 Go driver 测试）。

待扩充：恶意请求/HTTP auth、分页、异常序列/时钟回拨、同秒冲突、晚到修正、重复事件、同一 DB 多读写、进程崩溃 commit 前后、磁盘满、WAL 回收、备份恢复、commit snapshot pins、覆盖区间证据、行情额度、取消/饥饿、OAuth 到期、断线恢复、歧义 ACK、重连 epoch、慢客户端、cursor 过期及 resync、节假日/DST/半日/午休/夜盘、停牌/无成交/缺口、复权、权限变化。CI 真实 SQLite 三平台，SDK 编译；另设 opt-in 真实账户 smoke，不上传 secrets。OpenBar replay、Chan、Wave、Pine 同输入同 AsOf 同版本结果一致；上游原功能不回归。
