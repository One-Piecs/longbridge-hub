# Changelog

## Unreleased (v3 development, not a release)

- Phase 0: baseline recorded on go1.27.4 darwin/arm64. Root, persist and live modules build, vet and pass `-race`.
- Phase 1: persist module runs against the real modernc SQLite driver. New tests cover WAL, file mode, schema version guard, atomic rollback, idempotent replay, stale observations, invalid input, cancellation, range semantics, concurrent writers and pinned snapshots after reopen.
- live: added unit tests for price, session mapping and the non-regular session refusal.
- live: opt-in real smoke (US/HK/CN quote and daily bars) passed once. It exposed a hard-coded session=regular on pulled quotes, now "unknown".
- Tooling: `scripts/verify.sh` and `make verify` run the whole offline baseline. CI and Makefile use `go mod tidy -diff` so they no longer rewrite `go.mod`, and live tests run with `-race`.
- Committed `persist/go.sum` and `live/go.sum`. Removed the stale `SHA256SUMS` and ignored the `live/live` build output.
- Phase 3 (partial): `owner` package takes an OS advisory lock per data directory (flock, LockFileEx), tested across processes including crash release. `live` refuses to start when another owner holds the directory (`LB_HUB_DATA`). `Hub.Reconcile` and `Hub.Supervise` converge upstream subscriptions to the desired set after an ambiguous failure and start a new epoch; reported in `/v3/status`.
- Real subscribe smoke passed: repeated Subscribe is idempotent on openapi-go v0.31.0, push received, unsubscribe/resubscribe works.
- Fixed: `go.mod` of root now requires golang.org/x/sys (Windows lock); tidy check caught the stale live/persist go.sum.
- Phase 4 (partial): `calendar` package (US, HK, CN) with versioned snapshots and `At(time)` returning open, closed or unknown. Fixtures for 2026 were fetched from the provider. Half days, overnight periods and dates outside coverage are unknown, never guessed. Real fetch showed the provider omits half days from TradeDay; the snapshot builder merges them.
