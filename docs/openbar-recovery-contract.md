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
