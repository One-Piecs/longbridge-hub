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

## M2 pilot — opt-in gateway integration
Set LB_HUB_PERSISTENCE_ENABLED=true and optionally LB_HUB_PERSISTENCE_PATH (defaults beside OAuth config, data/market.db). Disabled by default, including embedded Hub. Profile namespace hashes member ID, quote level, package metadata, region and raw feed semantics. A connected identifiable profile is required; no offline authorization claim. Database IO is bounded and fails open to the original gateway. No database access on subscription callbacks.

Only raw US 1m dense same-session vendor intervals participate. No data is synthesized. Exact offset cache reads require a verified inclusive market-local cursor and closed dense range; date mode, gaps, DST ambiguity and other periods bypass. Latest queries retain L1 priority; a 20-row vendor tail must overlap the stored closed series exactly, including OHLCV and turnover, before merging. On any ambiguity use the original full query. A reused prefix retains its initial 24h evidence age. This proves only dense returned vendor row coverage, not complete exchange tape. fresh=1 is unchanged, and no persistent result is used for it. Health counters are additive only when enabled. No new WS message or source enum. Still pending: gap repair across sessions/sparse series, general paging, bounded disk retention, audit invalidation of persisted coverage, independent provider entitlement validation, and cross-platform/performance gates. Do not enable in production until those gates pass.

## M2 increment — fragmented dense history
ReadFragments returns rows and proof records in one transaction. Exact offset pages can combine separately verified dense fragments, including contiguous observed session-label transitions. A single missing contiguous interval is fetched through the existing limiter/singleflight with one known bar overlap on each available side; both forward and backward direction are tested. Require exact subpage timestamps/count and matching overlap including turnover. Preserve the oldest reused evidence timestamp; reject any omitted or revised overlap and fall back to the full original page. Wire errors propagate through the existing quota guard rather than causing an extra retry. A non-exact full response conditionally invalidates old coverage with its observation fence. Multiple disjoint holes, missing-calendar or non-trading intervals, other periods and sparse pages still use the original vendor path; no cross-weekend completeness claim. No live subscription changes.

## M3 increment — existing closed-bar audit persistence
Reuse the existing single low-priority audit worker, not a new polling loop or wire request. Optional adapter reserves the series generation before fetch and rejects a shared fetch that started before its persistence cut. Successful audited vendor pages are stored outside the live lock and after existing notices are sent. Only exact closed raw US 1m pages establish dense coverage; sparse or incompatible rows invalidate the bounded proof. Verified overlapping writes retain unaffected dense evidence fragments and revise OHLCV atomically. Late repaired trade notices enqueue a nonblocking bounded dirty event (128); a separate single worker invalidates all account/session scopes for that symbol/period/time. Any pending invalidation bypasses persistent reads; overflow or invalidation failure disables disk reuse for the run. The startup run marker drops proof and fences tokens after an unclean shutdown, retaining observations. Clean shutdown drains the queue before clearing the marker. Database must be dedicated to one Hub process; cross-process ownership enforcement, retention, real vendor validation and M4 performance gates are still pending. No live path disk/network wait and no OpenBar change. Existing audit availability still requires UnifiedUSSessions; no extra audit is enabled automatically.

The dirty event generation also fences already-read in-memory snapshots after the queue drains; duplicate late notifications still invalidate persistence even when the live notice was deduplicated. Close is idempotent for the optional persistence worker.
