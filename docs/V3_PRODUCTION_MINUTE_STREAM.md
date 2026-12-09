# Native production minute stream, initial supported scope

Engine.DesktopCandleStream joins the shared SDK trade dispatcher, provider
history, provider security board and trading calendar to the ported V2
aggregator. No database, factor registration, cache consent or research
checkpoint is involved. The initial capability is USMain, regular, 1m raw and guarded forward display. Unsupported combinations must fail and may use a separate fallback.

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
Calendar failure or an aggregator gap ends the attempt; extended sessions,
other markets/periods, quote-driven candles,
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
