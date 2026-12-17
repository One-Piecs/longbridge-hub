# Persistent market cache — M0/M1
Base: f675183 (includes candle subscription seed recovery fix).

## Frozen boundaries
- Existing gateway, WebSocket, fresh=1, strict-v1, rate limiter and recovery paths remain unchanged.
- SQLite is not yet initialized by Hub. No cache reads or writes affect production.
- No OpenBar changes. No automatic history downloads or new vendor requests.

## M1 contract
The isolated persistence package stores closed, eligible vendor rows only. Caller must prove finality and identity before committing. Namespace includes authenticated account/feed/entitlement and semantic version; never contains credentials. Series include period, adjustment and session mode, and row identity includes timestamp plus trade session. Raw and forward-adjusted, all and intraday series remain isolated.

Rows alone never establish completeness. Coverage requires explicit evidence from a future verified planner. Range endpoints are inclusive Unix seconds. A commit atomically writes rows and proof, invalidates overlapping prior coverage, and rejects a proven range that omits previously stored identities. Adjacent coverage is not merged in M1. Dirty invalidation conservatively removes entire overlapping evidence records. The store does not claim that an arbitrary caller-supplied proof is sufficient: M2 must validate cursor, calendar, entitlement, closed-bar cutoff and actual page boundaries before supplying proof. Zero-row proof requires positive no-data evidence.

Durable per-series generation is reserved before the fetch and consumed on commit; newer observations or invalidation fence old responses. Revisions advance only on actual OHLCV/turnover change. A failed transaction leaves rows and coverage unchanged. No live callbacks may access the DB synchronously.

## Gates
- Reopen, namespace/session/period/adjust isolation, partial rows, stale response, dirty invalidation, duplicate/invalid rows, omission rollback and explicit empty coverage tests.
- CI on feature branch; no main merge or release until green and reviewed.
- M2: authenticated namespace wiring, bounded Gateway integration, proof planner, interval coverage and quota-safe incremental backfill, fail-open storage errors and strict/fresh contract preservation.
- M3: asynchronous audited closed-row persistence, bounded queue and overflow recovery.
- M4: real vendor captures, license/retention validation, performance, fault injection, cross-platform builds. No performance claims yet.
