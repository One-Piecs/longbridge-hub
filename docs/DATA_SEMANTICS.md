# 数据模型与语义契约

## Dataset identity
规范符号 AAPL.US、700.HK、600519.SH、000001.SZ；映射 US:、HKEX:、SSE:、SZSE:。生产阶段补充稳定 instrument_id，处理更名/退市/复用。Dataset = symbol + source + scope + period + session + adjustment + basis。scope 是不可反查的账户/权限命名空间（不是密钥）；basis 包含价格口径、日历、复权与聚合版本。任何一项不同即新数据集。不得拼接数据源。

## 时间与值
UTC Unix 毫秒；OpenAt、CloseAt、EventAt、ReceivedAt、实际采纳时间/CommitID 各有含义。价格十进制字符串；成交量整数并明确单位，金额同十进制。未知值 null/empty，不伪造零值。OHLC 校验 H≥max(O,C)、L≤min(O,C)、价格正值、V≥0；异常记录与诊断分离。当前基础存储对 confirmed=true 检查 close time 存在且不晚于接收时间；真正的权威确认还需日历与提供方规则。

## 日历及交易阶段
支持 US/HK/SH/SZ 官方交易日历，时区 IANA、DST、节假日、半日市、午休、集合竞价、夜盘跨日期；规则具 effective_from/version。不能把 23/5 全局硬编码给全部美股；按交易场所、标的与实际供数权限判断。停牌、无成交、休市、缺口、未知分开。未知日历或超覆盖范围 fail closed。分桶基于交易阶段而非固定 UTC 时间差。

## K 线状态与版本
forming -> closed-time -> authoritative-confirmed -> revised；修正不覆盖历史版本。实盘行情的来源、确认状态和质量分别记录。当前 store 只保存观测与修正，不代表任何实际行情已经被确认。旧数据晚到需要按源序列、epoch 与时间对账；当前基础实现按 receipt time 判断，生产补充权威顺序与 last-observed watermark。

## Point-in-time
本地 DB 内 commit ID 锁定查询快照；0 表示 latest。首次下载历史不代表过去可见信息。生产补充 database UUID、snapshot manifest、commit monotonic sequence 和有效期，保留被回测引用的数据版本；时点查询与重建回放显式区分。禁止以今日复权数据冒充历史时点原始行情。

## 日历快照实现（calendar 包，2026-12-08 实测）
快照来自供应商 TradingDays/TradingSession（US、HK、CN 三个市场，CN 含沪深），记录版本与覆盖区间，测试夹具在 `calendar/testdata`。观测到的事实：HalfTradeDay 不在 TradeDay 列表里，快照合并两者；供应商 TradingSession 不含美股夜盘；A 股连续竞价结束为 14:57，14:57-15:00 集合竞价不在供应商时段内，因此该段报告为 closed，需要权威来源后再处理。半日市仅知日期不知收盘时间，所有时段内时刻返回 unknown；跨午夜时段的交易日归属未提供，返回 unknown；覆盖区间外返回 ErrOutOfCoverage。生产使用前需交叉核对交易所公告。

## Provisional trade-derived minute foundation
`realtime.AggregateMinute` is a bounded pure aggregation function, not an authoritative candle or running stream engine. One caller-declared canonical Dataset, one nonzero connection epoch, one regular-session minute, unadjusted only. `MinuteBasis(calendar)` returns trade-minute-v1:<calendar version>; never mix with date-v1 fetched bars. Input must be eligible executed trades with stable IDs, nonzero unique ordering sequence within the batch, event/receipt timestamps and individual positive trade size (not cumulative quote volume). All receipts must be <= asOf; event_at <= received_at; event timestamp inside the exact half-open minute and bucket inside a declared regular window. Unknown day/half day, outside session and unsupported basis fail closed. Sort semantics: open/close by (event_at,sequence), extrema exact rational decimal comparisons, equal-price representations deterministic, volume checked int64 sum. Duplicate ID with identical economic/ordering fields deduplicates (earliest receipt retained); conflicting ID or sequence rejected. Max 10000 input trades per batch, empty minute returns no observation. Result close_at is the declared derived bucket end, not authority; confirmed=nil, received_at=max contributing earliest receipts, revision/commit_id not assigned. No write, historical availability claim, empty-bar synthesis, or coverage upgrade. Caller must supply actual adapter eligibility, identity and epoch isolation; this package does not prove them. Production stream state, late/corrected/cancelled trades, reconnect reconciliation and authoritative confirmation remain pending.

## Bounded provisional minute stream
`realtime.NewStream` owns one fixed canonical dataset and calendar, one explicit nonzero epoch, current wall-clock minute plus retained preceding minutes (RetainMinutes=1..120), MaxTrades=1..100000 total unique retained trades and 10000 per minute. `Apply(epoch, trade, asOf)` validates the same causal and regular-session contract as AggregateMinute, rejects stale/future epoch, adopts at nondecreasing caller clock, deduplicates retained IDs/sequences across minute buckets, keeps first accepted receipt for identical deliveries. A new eligible trade creates a local minute revision and KnownAt (adoption time), independent of receipt; Late means adopted at/after minute end. Revision starts at 1 per epoch and bucket; epoch is included in updates. Neither local revision nor KnownAt is a durable cursor. Future observations are rejected. Advance prunes time-expired buckets and their ID/sequence records even without new trades. No fabricated empty bars; a late event outside retention, trade conflict, invalid same-epoch trade or capacity rejection sets sticky RepairRequired and bounded last reason/counter. MarkGap records an explicit adapter-reported gap; never infer gaps from sequence jumps. ResetEpoch requires a strictly newer epoch, clears all old provisional state, retains repair-required even if labels overlap. Snapshot returns sorted independent copies of retained bars, not historical replay or a complete feed; normal eviction is not a gap. The current implementation reuses pure batch aggregation for each update (O(n) per accepted trade), not yet production throughput qualified. Per-stream bounds only; owner registry/global limits and actual adapter identity/epoch guarantees pending. No persistence, authoritative confirmation, synthetic bars or automatic repair.
