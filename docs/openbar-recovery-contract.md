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
