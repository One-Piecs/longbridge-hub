# 21:00 边界合成验证记录

由 `scripts/boundary-21-check.sh` 自动追加。探针订阅 `session=all` 约 13 分钟，判定两件事：

- 20:55–20:59（交易所维护暂停内）**不得**出现由 Hub 合成的 bar
- 21:00 之后**必须**立即出现第一根 `Overnight` bar

字段：`pre21_bars` = 20:xx 收到的夜盘 bar 数；`post21_bars` = 21:xx 之后的夜盘 bar 数；`first_post21` = 第一根的时间；`BARS_IN_PAUSE_TAIL` 非空即失败。

| 时间 | 结论 |
|---|---|
| 2026-12-07T16:28:55+0800 | 冒烟（15s 窗口，仅验证链路）：pre21_bars=1 post21_bars=0 —— 03:28 ET 不在边界窗口，属预期 |
