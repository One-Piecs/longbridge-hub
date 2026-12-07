# 23/5 开盘后检查记录

由 `scripts/post-open-check.sh` 追加（`scripts/post-open-once.sh` 为一次性调度包装）。

每次记录：T1 会话接口判定、`dirtyCandleSeriesCount`、`overnight` 跳过数、上游 epoch、最近 1m K 线、当日 `intraday` 历史行数。

| 本地时间 | T1 | dirty 序列 | overnight 跳过 | epoch | 最近 1m K 线（`session=all`，含年龄） | 今日 intraday 行数 |
|---|---|---|---|---|---|---|

> 说明：`session=all` 的最近 1m K 来自**供应商**（全球时段内即 `Overnight` 行），不是 Hub 合成；Hub 只保证不因夜盘 tick 毒化 series。
| 2026-12-07T15:44:54+0800 | ABSENT | 0 | 120088 | 20 | 5:2026-12-07T07:44:00.000Z:Overnight:age=54s | 0 |
| 2026-12-07T22:32:06+0800 | ABSENT | 1 | 0 | 9 | 5:2026-12-07T14:32:00.000Z:Intraday:age=5s | 3 |
