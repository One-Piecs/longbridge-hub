# V3 minute integrity development gate

The regular raw date-v1 cache and the trade-minute-v1 provisional aggregator
are different datasets. Never splice them without an explicit authority and
handoff contract. Quote updates are not executed trades.

- The durable raw writer rejects confirmed-to-unknown/provisional changes
  atomically. Stale receipts are ignored; an actual confirmed correction can
  reduce high, increase low, or reduce volume. No max/min volume clamp.
- MinuteRefreshPlan and RefreshMinuteOnce define an explicit bounded unit of
  work using the existing guarded history coalescer and a pinned calendar.
  Recheck the elapsed regular trading-day prefix; skip unknown, closed and
  half-day dates. Allow a two-minute post-close observation attempt. Existing
  verified coverage may be skipped. No bars synthesized, no finality inferred,
  no missing row deletion. No new live worker or route in this commit.
- Date-by-date SDK responses currently carry unknown finality and coverage;
  these do not certify continuous acquisition. Explicit producer authority,
  live runner lifecycle, cross-date repairs and user-visible health are
  subsequent gates. No automatic provider calls introduced here.

## Bounded opt-in live owner runner

The same persistent coalescer runs sequential batches with explicit config before OAuth. Defaults disabled. Example, only after the owner confirms retention and local budget:

```text
LB_HUB_MINUTE_REFRESH=1
LB_HUB_MINUTE_SYMBOLS=AAPL.US
LB_HUB_MINUTE_CALENDAR_VERSION=longbridge-openapi-go-v0.31.0@2026-12-08
LB_HUB_MINUTE_INTERVAL=30s
LB_HUB_MINUTE_BATCHES=20
```

1–8 explicit symbols (also bounded by the existing symbol budget), 15s–5min interval and 1–120 batches. Skipped closed/unknown dates count against batch limit. Restart is an operator decision; budget persists. GET /v3/minute-refresh-status requires the reader token and exposes aggregate counts, not symbols or credentials. Success means a fill completed, not coverage, finality, or real-time entitlement. Cancellation joins the runner before closing storage; no extra connection or alternate provider. Cross-day repair, provider push, and confirmed authority remain open. The bundled calendar expires at the end of 2026; do not extrapolate it.

## Opt-in completed-session gap repair

Set LB_HUB_MINUTE_REPAIR=1 only together with the explicitly enabled minute runner. Scan the current and two preceding market-local dates, only fully elapsed known regular session windows after a two-minute grace; no lunch, weekend or unknown half-day requests. Missing minute labels are diagnostic, not proof of trades or provider loss. Persist one stable task per affected full window with unchanged generation on rediscovery. Dispatch at most one extra low-priority repair attempt per batch, with three lifetime attempts per task and a five-minute cooldown, under the same existing history budget. Only configured datasets participate. Recheck row presence after a successful fill. Never delete or acknowledge tasks or fabricate coverage. Counters are process-local; tasks survive restart. An exhausted queue or scan failure is observable; there is no silent eviction. This does not scan every historical date or prove authoritative completeness.

## Raw writer diagnostics

Authenticated GET /v3/candle-quality in persistent mode returns process-local repository-wide counts of changed stale rows ignored, confirmed downgrade attempts rejected, committed revisions, committed confirmed revisions and committed revisions with a reduced high, raised low or reduced volume. The comparison uses exact decimal prices. No monotonic clamping or rejection based on shrinkage alone. A rolled-back transaction cannot increment committed-revision counts. Confirmation is a producer claim, not proof of authoritative provider correction. Counts reset on restart; no symbols, data values or credentials are returned. Gap status totals may be partial if scans fail; consult gap_scan_failures and durable /v3/repairs tasks. No schema migration.
