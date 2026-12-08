# 21:00 边界合成验证记录

由 `scripts/boundary-21-check.sh` 自动追加。探针订阅 `session=all` 约 13 分钟，判定两件事：

- 20:55–20:59（交易所维护暂停内）**不得**出现由 Hub 合成的 bar
- 21:00 之后**必须**立即出现第一根 `Overnight` bar

字段：`pre21_bars` = 20:xx 收到的夜盘 bar 数；`post21_bars` = 21:xx 之后的夜盘 bar 数；`first_post21` = 第一根的时间；`BARS_IN_PAUSE_TAIL` 非空即失败。

| 时间 | 结论 |
|---|---|
| 2026-12-07T16:28:55+0800 | 冒烟（15s 窗口，仅验证链路）：pre21_bars=1 post21_bars=0 —— 03:28 ET 不在边界窗口，属预期 |
| 2026-12-08T09:53:04+0800 | ❌ 探测无效：hub 当时不可达（`dial 127.0.0.1:44130: connection refused`），进程在 09:56:12 才重新 listen；窗口内未取得任何 K 线证据 |
| 2026-12-08T10:02:00+0800（=21:02 ET） | ✅ 半程证据：`session=all` 订阅 45s 收到 238 帧，全部 `session=Overnight`、首根 `2026-12-08T02:02:00Z`；21:00 之后**确实**立即出夜盘 bar |

### 2026-12-08 说明

- 自动任务在 09:53:04 启动时 hub 正处在一次重启中（旧进程已退出、新进程 09:56:12 才 LISTEN），
  因此 dial 直接失败，**这不是边界行为失败，而是可用性窗口被重启吃掉**。
- 失败原因未能定位：无崩溃报告（`~/Library/Logs/DiagnosticReports` 无 `longbridge-hub*`）、
  无 jetsam/内存压力记录、launchd 计数被重置（`runs = 1`、`last exit code = (never exited)`），
  而 plist 未被改写（mtime 2026-11-30）。列为待查项。
- 任务脚本已改：探测因 `connection refused` 失败时**不再自删任务**，改为保持挂载等待下一个边界
  （此前会静默丢掉窗口）。任务已按 `scripts/com.longbridge-hub.boundary21.plist` 重新挂载，
  下次触发 2026-12-09 09:53 CST。
- 仍未取得："20:55–20:59 不出 bar" 这半程证据（窗口已过），需下一个边界补。

