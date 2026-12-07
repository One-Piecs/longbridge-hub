# 23/5 开盘后检查记录

由 `scripts/post-open-check.sh` 追加（`scripts/post-open-once.sh` 为一次性调度包装）。

每次记录：T1 会话接口判定、`dirtyCandleSeriesCount`、`overnight` 跳过数、上游 epoch、最近 1m K 线、当日 `intraday` 历史行数。

| 本地时间 | T1 | dirty 序列 | overnight 跳过 | epoch | 最近 1m K 线 | 今日 intraday 行数 |
|---|---|---|---|---|---|---|
