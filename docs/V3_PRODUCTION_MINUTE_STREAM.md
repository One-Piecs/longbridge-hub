# Native production minute stream, initial supported scope

Engine.DesktopCandleStream joins the shared SDK trade dispatcher, provider
history, provider security board and trading calendar to the ported V2
aggregator. No database, factor registration, cache consent or research
checkpoint is involved. The initial capability is USMain intraday raw and guarded forward display. Unsupported combinations must fail and may use a separate fallback.

The initial history snapshot is emitted immediately. On the first regular
trade received in its event minute, the stream adopts the current minute
as the bootstrap boundary and applies the V2 overlapping seed-tail logic.
The bootstrap minute is explicitly ambiguous; its provisional volume may
overlap the provider seed. A stale initial snapshot is refreshed once.
Pre-boundary events are excluded. An independent one-second timer finalizes
local buckets and queries recent provider candles beginning at open+65s.
An exact matching row replaces the provisional bar; missing rows and pull
errors are retried at ten-second intervals, at most six attempts. Corrected
labels are fenced against late stream revisions. An exhausted repair ends
the stream; no synthetic missing bar or durable coverage is asserted.

The V2 local close flag is separate from Bar.Confirmed (nil). The
float-derived display bar is not a durable exact-decimal observation.
Calendar failure or an aggregator gap ends the attempt; other markets/periods, quote-driven candles,
per-series coalescing and OpenBar integration are follow-up work.

Recovery now wraps each fully drained attempt in a new generation. A
reconnecting/stale event precedes replacement of the entire provider
snapshot. Capacity, explicit discontinuity and lifetime expiry retry with
1/2/4-second backoff, at most three retries without sustained live traffic.
Permission, unsupported scope and invalid requests are terminal. A bounded
packet replay ledger excludes identical repeats and rejects conflicting or
unrecognized older packets; sequence jumps do not establish completeness.
The chart adapter must replace on generation changes, not append snapshots.

Short same-day gaps between observed regular minutes (up to 15 missing
labels) schedule bounded provider queries. An actual returned bar replaces
the missing label. If the label remains absent after successful provider
queries, emit an explicit unverified_gap event; it may be a no-trade minute.
Longer gaps require a fresh snapshot. Recent repair reads now request 32 rows.

Forward display uses the provider's forward snapshot and forward repair rows,
while the aggregator receives only raw seeds and raw trades. At admission
and repair, overlapping elapsed same-New-York-date raw/forward OHLC must
match in exact decimal value. At least one completed witness is required.
Prior-day differences are expected and are never used as evidence. Raw
live tails remain ambiguous/provisional, not verified adjusted observations.
No witness (including the first trading minute), a mismatch, or a changed
trading date requires provider polling or a new attempt; no fabricated
factor or persistent factor registration is used. This guard is evidence
of observed equality, not a guarantee of future price basis equality.

Intraday production candidates now use the V2 session-anchored buckets for
1m, 5m, 15m, 30m and 1h, including regular and all-session requests. Each
attempt owns its aggregation state; RTH and ETH never share a seed. Only
the uniquely session-aligned current raw history row seeds a live bucket.
Repairs start five seconds after the actual clipped session bucket close.
Overnight synthesis is enabled only for all-session attempts; the V2
23/5 schedule and date-gated maintenance window apply. Provider history
session labels are not exposed by the stock SDK: current seed labels are
checked against the V2 session schedule, not treated as authoritative.
Forward evidence is restricted to the current trading date, including the
overnight business-day transition. Real overnight provider entitlement,
seed and correction coverage still require live validation.

All thirteen V2 native intraday periods now have explicit desktop query
and pinned protobuf enum mappings (including 2m/3m/10m/20m/45m/2h/3h/4h).
Only the volatile desktop contract is widened; strict research history,
HTTP query validation and storage coverage remain unchanged. No new
resampling algorithm is introduced. Non-native custom intervals still
need the V2 grouped-history adapter.

Quote-driven candle preparation: the existing single SDK quote callback
now retains cumulative OHLC/volume/turnover and the patched protobuf
incremental volume/turnover and tag in volatile value fields. These
fields are excluded from quote JSON/SSE. The V2 input adapter rejects
missing required daily OHLC or missing incremental turnover; stock SDK
quotes cannot be admitted. No second quote subscription is created.
This is only the input boundary: daily/index live composition, socket
loss/replay fencing and historical correction remain separate tasks.

Quote-driven candidate composition: USMain regular daily and V2-classified
US index regular intraday/daily use the existing Hub quote listener, a
native socket epoch fence, and a per-attempt quote replay ledger. Daily
uses cumulative OHLCV, indices use the native incremental fields. Daily
forward admission requires a current provider local-midnight label, equal
raw/forward daily opening prices and same-day elapsed 1m evidence; otherwise
use provider polling. Repair remains provider history based. The path is
not live-verified; quote decoder errors that do not close the socket are
not yet a proven loss signal. Extended index sessions and non-US markets
are not admitted by this candidate.

Batch A extends the display-only stock/index session classifier to supported
HK/CN boards with exchange-local calendar dates and V2 lunch breaks. ETH
remains US only. Calendar week/month bars are refreshed from exact provider
history after quote activity (15-second tick) or a 60-second idle interval;
period rollover reinitializes the snapshot. No weekly/monthly OHLCV is
invented from current quotes. These paths are candidates pending CI and
real provider permissions/label validation.

Concurrent identical DesktopHistory requests now share one in-flight RPC
within a single authorized service; each caller gets a detached copy. The
key includes symbol, period, session, adjustment, count and end time. No
completed result is cached. A canceled leader ends the shared RPC; waiters
can cancel independently. A planned stream deadline with an existing
snapshot renews rather than exhausting the retry budget during idle markets.
When the calendar admits overnight and no recent eligible overnight trade
arrives for ten seconds, the stream hands off to existing provider-forward
polling via an unsupported-live-delivery error. This is a provider-history
bridge, not the V2 sub-second quote-assisted OHLCV overlay.
