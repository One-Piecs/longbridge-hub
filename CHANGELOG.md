# Changelog

## Unreleased (v3 development, not a release)

- Phase 0: baseline recorded on go1.27.4 darwin/arm64. Root, persist and live modules build, vet and pass `-race`.
- Phase 1: persist module runs against the real modernc SQLite driver. New tests cover WAL, file mode, schema version guard, atomic rollback, idempotent replay, stale observations, invalid input, cancellation, range semantics, concurrent writers and pinned snapshots after reopen.
- live: added unit tests for price, session mapping and the non-regular session refusal.
- live: opt-in real smoke (US/HK/CN quote and daily bars) passed once. It exposed a hard-coded session=regular on pulled quotes, now "unknown".
- Tooling: `scripts/verify.sh` and `make verify` run the whole offline baseline. CI and Makefile use `go mod tidy -diff` so they no longer rewrite `go.mod`, and live tests run with `-race`.
- Committed `persist/go.sum` and `live/go.sum`. Removed the stale `SHA256SUMS` and ignored the `live/live` build output.
