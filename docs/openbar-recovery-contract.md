# OpenBar recovery snapshot contract

The existing endpoints are cache-first. A recovery request can opt in to
`fresh=1` on `GET /v1/quote` or `GET /v1/kline`. This bypasses the live
subscription and TTL caches but uses the existing batcher/singleflight and
priority rate limiter. Failure is returned to the caller; stale cache is not
substituted. Existing clients and default endpoint behavior are unchanged.

A fresh response is a vendor snapshot, not a guarantee of real-time entitlement
or complete trade history. Clients must retain a per-series timestamp/epoch
watermark, merge with concurrent pushes without regressing state, and treat
missing rows as unresolved. A snapshot is not permission to replay historical
alerts or orders. Use this option only for active recovery and budgeted checks,
not on every frame.

Validation: `go test -count=1 -run TestRecoveryFreshSnapshotsBypassCaches ./hub`.

Successful fresh requests explicitly return `"fresh": true`. A legacy Hub
may ignore the query parameter, so consumers must not infer freshness from
zero cache hits or a successful HTTP status alone. This is proof of the
request path, not of vendor data entitlement or event-time freshness.

## Shared US session backing (opt-in)

Set `LB_HUB_UNIFIED_US_SESSIONS=true` for a standalone Hub, or
`HubConfig.UnifiedUSSessions = true` in an embedded Hub. For US intraday
periods the first RTH or ETH subscriber seeds a single SessionAll series.
Additional clients consume filtered RTH or full ETH views without forcing a
reseed. Raw RTH cache reads may project the shared ring only when enough RTH
rows are available; otherwise normal upstream history retrieval applies.
Daily and higher periods, non-US markets, and adjusted-price bases are not
changed. This does not imply overnight trade entitlement or a complete tape;
`LB_HUB_OVERNIGHT_MODE=synthesize` remains a separate explicit opt-in.

## Quote-driven candle price preview

Unified-session reliable connections advertise `candle_price_preview`.
For USMain intraday series a `candle_price_preview` frame carries a
calendar-validated session, barTime, eventTime, price and hasTradeActivity.
Both times are Unix seconds. It is a disposable display hint, not an OHLCV
revision, and does not mutate the Hub candle cache or assert finality. RTH
clients receive only Intraday previews. Clients must reject old observations,
keep previews out of alerts/strategies/history, and reconcile from the normal
candle stream or fresh K-line endpoint. Maintenance, unknown coverage, stale
quotes and inherited packet prices cannot produce previews.

## Hub closed-bar audit (unified US series)

One worker checks eligible shared US intraday series at low priority, at most
one request per five seconds (per-series active cadence one minute, idle five
minutes, best effort). It compares the recent 20 vendor rows that were closed
before request start, including a missing trailing bar, against the retained
live ring. Differences mark the ring ineligible for cache-first reads and emit
`candle_reconcile_needed` on reliable connections. The frame is a repair hint,
not a gap/reconnect command or a confirmed candle. from/to are inclusive Unix
seconds. Clients still apply a fresh snapshot with their own push watermark.
Audit results do not rebase the live trade aggregator or assert complete tape
coverage. A rolling clean audit cannot clear a previously found older gap;
a new seed or transport epoch is required. Health exposes audit attempts,
failures, mismatches, and dirty series. This first stage intentionally keeps
client periodic recovery as a safety net.

## Closed-row vendor repair

The native Longbridge upstream now supplies an optional local audit cut. A
closed vendor row can be inserted or revised in the aggregator and shared
ring only when the subscription generation, row state and late-event counter
still match the cut. Forming candles retain their trade state. Repairs advance
the row revision; a delayed tick touching a repaired row invalidates its
verification instead of blindly adding volume. Subsequent audits query the
vendor again. Reconciliation notices carry optional repairedCandles; these
are history corrections, never live trade events. Older unresolved rows remain
tracked (bounded); a clean rolling page cannot clear them by omission. This
is not a verified tick-level snapshot cut, and cannot repair a dirty or
unknown-calendar aggregator, absent vendor rows, or gaps outside the audit
window. Existing clients still use the same reconciliation hint.

## Unverified row integrity

Unified US intraday streams report ambiguous forming rows as exact pending
bucket times on reliable reconciliation notices. This does not assert a
vendor tick cut. New subscribers exclude marked/ambiguous rows from their
live seed and receive a reconciliation notice for unresolved history.
The optional pendingTimes list is Unix seconds; pendingOverflow means the
bounded list is incomplete and must fail closed. A consumer may continue
display, but must not treat an unresolved forming bar as a verified closed
bar. The same mechanism covers detected short gaps and late repaired trades.

Integrity notices generated during subscription publication are buffered in
the same bounded pending queue as live events and drained before pending
bars. First overflow is a reliable unknown-coverage transition, including
for RTH views; queue overflow fails closed. Stale rejected pushes cannot
mark a clean row dirty. The concurrent subscription regression exercises
32 mixed RTH/ETH clients sharing one upstream seed (mock upstream, not a
live entitlement or throughput benchmark).

## Scheduler load and capacity acceptance

The default unique-symbol subscription budget is global (480 in the Hub
configuration, not an assertion of actual vendor entitlement). Multiple
clients and chart periods share that symbol budget. Mock tests cover
100, 300, 480 and a rejected incremental request to reach 500, plus a
480-symbol refresh sweep in ten batches of at most 50. Quote refresh uses
a deterministic oldest-attempt order. Health exposes due refresh/audit
counts, missing quote cache entries and oldest attempted request ages.
These metrics do not assert exchange freshness. With one audit per five
seconds, 12 active series/minute is only a theoretical upper bound before
wire latency and limiter contention; 60 seconds is not a guaranteed SLA.
Old transport-generation initial quote snapshots are discarded; pending
candle notices are cleared along with old events at epoch invalidation.

## Shared recovery admission

The HTTP quote batcher also handles periodic subscription quote refresh
when constructed by MarketGateway. Requests overlapping its 40 ms window
share one symbol union and limiter admission; higher priority waiters
promote that batch. Initial subscription seed behavior is unchanged.
A batch has at most 1024 pending callers, a 30-second lifetime after
flush, and cancels when its last active caller leaves or the gateway
closes. Distinct windows may still require separate vendor calls.

Fresh raw all-session US intraday requests for up to 20 rows share the
same in-flight 20-row vendor query as the Hub candle audit, while each
HTTP caller receives only its requested tail. Other count, adjustment,
symbol, period and session keys remain distinct. There is no TTL replay
on the fresh path. The audit checks the actual fetch start against its
local repair cut and discards a result that started before that cut.
An overlapping active request may therefore defer an audit until its
next scheduled attempt; it cannot rebase a closed row with an old cut.

## Vendor seed open preservation

A seeded forming candle has a vendor opening price but no verified
tick cut. The first local trade establishes local event-time ordering,
not the bucket's original opening trade. Subsequent out-of-order trades
must not replace that seeded open. High/low and the latest locally
observed price can still update provisionally; overlap volume remains
ambiguous until a closed vendor audit. The MUU regression is synthetic
and does not assert the screenshot's actual vendor OHLCV.

## Independent HTTP transport diagnostic

The pinned Go SDK v0.31.0 already contains an official
`examples/quote_http_compare` example. Hub's explicit read-only
`GET /v1/kline/http-diagnostic` uses its existing authenticated SDK HTTP
client and POST /quote/candlesticks with numeric request fields matching
the official terminal. Use the same symbol, period, count, adjust and
session as /v1/kline?fresh=1. It requires the normal Hub bearer token,
uses low priority and the same wire quota, does not read or write chart
caches, and returns decimal price strings, explicit session and transport.
It rejects malformed or ambiguous session rows instead of defaulting to RTH.
It is a diagnostic probe only: no automatic HTTP source selection and no
claim that either transport matches the consumer app. Real account and
regional HTTP availability must be checked before a production rollout.

## OHLCV ingress audit

WS current and historical vendor pages reject invalid OHLCV, unknown sessions, incompatible intraday sessions, null and duplicate identities before cache or aggregation. Daily cumulative quotes reject older event timestamps and same-second volume regressions; initial vendor volume cannot be replaced by a smaller bootstrap quote. Sorting uses time and session identity. No change to volume-unit mapping, trade filters, HTTP selection or official data entitlements.

## Forming frame cumulative ordering

Within the same minute-candle revision, ordinary provisional frames cannot
rewind the shared ring's cumulative volume or shrink its observed range.
Confirmed rows and higher explicit revisions retain their existing ordering
semantics; price-only trades may still change Close. This applies before
broadcast to subscribers. A volume-only trade after a vendor seed no longer
establishes a price watermark. No additional vendor requests are introduced.

### Flat zero-volume minute bootstrap

For an untouched US minute seed with flat positive OHLC and zero volume,
the first locally observed trade eligible for both price and volume may
replace the carry-forward range. This is only a provisional observation:
Ambiguous stays true and vendor closed-bar reconciliation remains required.
Existing traded seeds, confirmed mode and volume-only trades retain their
previous behavior. The live ring allows this narrow zero-to-positive
ambiguous transition without treating the placeholder extreme as a real
trade. No additional upstream request is introduced.
