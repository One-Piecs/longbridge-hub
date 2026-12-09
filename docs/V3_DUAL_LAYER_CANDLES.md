# V3 dual-layer candle model and SDK provenance

Decision: prefer source OHLCV snapshots, not quote-derived candles. The
current production-oriented V3 development path keeps display quotes and
persistent date-v1 raw history separate. Quote samples are not trades;
daily extrema and volume cannot reconstruct intraminute extrema. Do not
mix quote/trade-derived values into raw history, adjusted candles, indicators,
replay or trading inputs. Fetched history is the reconciliation reference,
not a verified completeness/finality certificate.

## Source audit (2026-12-09)

- Go SDK v0.31.0 commit 2bb61e3acb6ab0d155736e0dba38847fa2476646:
  https://github.com/longbridge/openapi-go/blob/2bb61e3acb6ab0d155736e0dba38847fa2476646/quote/context.go
  exposes OnQuote, OnTrade and history queries, not SubscribeCandlesticks or
  OnCandlestick. Its core only registers the four ordinary push types.
- Pinned Go protobuf gen/go v0.7.0 tree fe384da83d207e7daa2dad31ae14e40a3f91cfa8:
  https://github.com/longbridge/openapi-protobufs/blob/gen/go/v0.7.0/quote/api.proto
  defines push 101-104, ordinary QUOTE/DEPTH/BROKERS/TRADE subscription
  types and no PushCandlestick message or command 105.
- Official Rust SDK source inspected at 0b7973d365f1c2b8655e9c9903ba14331f610b2b:
  https://github.com/longbridge/openapi/blob/0b7973d365f1c2b8655e9c9903ba14331f610b2b/rust/src/quote/core.rs#L662-L780
  seeds local candle state using recent historical candles and subscribes to
  QUOTE and TRADE. Its merge_candlesticks_by_quote/trades and handle_push
  methods generate local candle callbacks (including confirmation on append).
  Thus a convenience SDK callback is not evidence of a provider-native
  snapshot stream or independently authoritative finality.
- Official documentation also describes a cmd 105 push:
  https://open.longbridge.com/docs/api/ws-push-candlestick
  but the documented push envelope alone does not establish the actual
  subscription command, live entitlement, delivery, reconnect behavior,
  or equivalence with historical bars. The older binary command list
  https://open.longbridge.com/docs/socket/biz_command omits it.

These are scoped source observations, not a claim that no server-side
candlestick service exists. No network subscription or auth was attempted.

## Executable offline audit

    cd live
    go run . candle-sdk-audit

This command requires no config, credentials, database, SDK construction,
or network connection at runtime. It reports actual compiled method and
protobuf surface. CI pins the expected results; SDK changes require review
rather than automatically activating new data sources.

## Admission gates

1. Continue bounded same-source minute refresh, correction and gap repair.
2. Quote stays display-only. A full provisional candle requires separately
   established provenance, a seed boundary, version/epoch handling and an
   independent display channel; never overwrite date-v1 history.
3. Before any native adapter, obtain a supported subscription contract and
   explicit owner consent, then observe actual push frames and compare
   complete OHLCV with independent history across minute rollover, late
   corrections, sessions and reconnect. Do not assume cmd 105 is supported
   by this client. No second SDK owner or unguarded raw protocol bypass.
4. Compare provisional snapshots with independently fetched history, without
   promoting local confirmed to provider finality. Maintain unknown coverage
   until supported by evidence. No default change or release until live
   acceptance and the existing cross-repository gates pass.

## SDK v0.33.0

The live module is now pinned to v0.33.0 (released 2026-12-04). The exact checksums and module verification came from the successful SDK upgrade audit workflow 48116374207. The five inspected Go quote source blobs and the protobuf/protocol dependency versions are unchanged from v0.31.0. Offline candle-sdk-audit still reports no native candle subscription/callback/cmd 105 support in the compiled surface. Calendar snapshot version identifiers retain the SDK version used when originally captured; they are provenance, not current dependency versions. No provider call was made.

## Offline seed / trade handoff contract

A Handoff instance starts only after the caller has observed a subscription ACK for a normalized trade epoch. Cut at the next complete minute; exclude earlier events rather than adding them to a partial history candle. While a bounded 1–120-minute local reference read is in flight, collect post-boundary normalized trades in the existing bounded Stream. Adopt disjoint history and provisional state atomically, never merge their volumes. Reject truncated or overlapping seed, future receipts, stale epoch, failed read, clock reversal, pre-admission eviction and reported disconnect. Provisional display is suppressed until seed admission and revoked on discontinuity. Reference seed is a cache view, not a durable cursor or coverage proof. Reconnect requires a new handoff; no provider connection, persistence or automatic promotion is implemented by this module. Actual SDK stable trade identity, eligibility and ACK semantics remain mandatory integration gates.

## Candidate SDK batch identity (offline only)

The v0.33.0 PushTrade contains packet-level Sequence and an ordered trade slice, no per-execution ID. The offline candidate adapter preserves seconds-to-ms conversion, direction, sale type, session and exact batch positions. Per-epoch sequence plus position gives a *candidate* unique identity; it is not an exchange ID or verified provider contract. Equal-value trades in distinct positions retain their distinct volume. Remember 4096 packet digests, suppress exact retransmissions, revoke conflicting or unrecognized older packets. A sequence jump alone is not loss evidence. Apply holds the publication lock for the whole packet; any partial failure revokes the epoch and exposes no provisional rows. Only US regular-sale empty trade type is provisionally admitted in this experiment; other regular sale types revoke until an eligibility policy is established; extended sessions are excluded. No live callback, subscription, or storage writer is mounted. Provider packet identity, replay across sequence values, ordering and filtering remain unverified.

## Provisional wire v1 (offline contract)

A single-stream authenticated GET handler at /v3/provisional-minute?symbol=... emits a bounded full envelope lbh.provisional.minute.v1. The owner supplies a fresh 128-bit stream ID per epoch; the handler never subscribes or fetches. Reference is the date-v1 dataset; provisional dataset has its distinct trade-minute-v1 calendar basis. Epoch, local revision and volume are decimal strings; no durable commit, finality or authoritative promotion fields. Explicit waiting/active/revoked, known-at/receipt, boundary, retained-from and as-of are transmitted; both certification flags remain false. Revoked and waiting expose no candle rows. Handler is not mounted in the live service and capability is not advertised. Synthetic cross-repository fixture uses the actual HTTP handler and BatchHandoff. Full snapshots avoid revision cursor complexity; delta/SSE transport is intentionally deferred.

## Offline provisional SSE

Authenticated GET /v3/provisional-minute/events?symbol=... streams the existing full provisional envelope, with consecutive connection-local frame IDs, immediate first frame, 1s cadence, at most 240 frames and 4min lifetime, 128KiB frame limit, bounded write deadline and one concurrent reader per handler. Revoked frame terminates the stream; no Last-Event-ID resume, upstream calls or live mounting. Full frames intentionally avoid delta base ambiguity. Cross-repository CI consumes real HTTP SSE bytes. A provider adapter remains a separate gated task.

## Owner-only bounded live trade probe

`cd live && go run . trade-probe -allow-provider -symbol AAPL.US -duration 60s -max-batches 128` is an explicit provider authorization, not a startup flag. Run only in a permitted regular market session with the existing LB_CLIENT_ID and owner data directory, and with the production Hub stopped. The same owner lock and fixed loopback port prevent a second V3 owner. No HTTP service, market database writes, raw trade retention, history query, or provisional publishing. One application-initiated Subscribe with first push false, capture before-ACK separately, stop on 30–120s duration, 1–256 callback batches, cancellation or observed reconnect; close SDK context. SDK reconnect notification occurs after its internal resubscribe, so the probe cannot guarantee no extra wire-level subscription. OAuth/connection setup precedes the sampling duration. Summary JSON records callback-level sequence/order anomalies, equal-valued entries, sale-type/session counts, and lag; no claim of execution identity, completeness or production readiness. Equal payload at different sequence is only an observation, not dedup proof. This command is tested offline and has not been run against the provider. Newly captured calendar versions reflect v0.33.0; existing captured records retain their provenance.

## Raw rolling snapshot cross-repository fixture

TestOpenBarRawRollWireContract writes 1024 synthetic confirmed minute rows in a temporary SQLite database and records the real authenticated history HTTP handler responses, including four seed pages, a consumed outside-window event, an overlapping confirmed correction, a two-row tail pin, an independently selected full snapshot at the same commit, and a revision page containing a later commit. It emits response payload bytes and elapsed handler nanoseconds for a sparse-update case; measurements are local fixture observations, not production latency or a standalone SQLite benchmark. No provider or coverage claim. HUB_SYNTHETIC_RAW_ROLL_OUT exports synthetic transcript for OpenBar equivalence tests.

The raw rollover fixture also prunes the old outbox prefix with the real owner maintenance API, records a fresh tail followed by a real HTTP 409 for the expired prior cursor, and exports a full recovery snapshot. This exercises actual SQLite retention, not a mocked status. No automatic retention or production writes are introduced.

## Bounded multiplexed quote SSE

Authenticated GET /v3/events?symbols=AAPL.US,MSFT.US accepts 1..4 distinct normalized symbols (also constrained by QuotePolicy.MaxSymbols); legacy symbol= remains compatible. One ordered queue and a reference per symbol; capacity preflight precedes RPCs. Existing upstream symbols are reused. Partial startup failures revoke the whole local listener and enter existing reconciliation; only attempted upstream symbols are tracked, not unattempted ones. Overflow closes the complete listener and discards its queued events; cleanup covers all its symbols. Stream start budget is charged per requested symbol (including shared ones), not per HTTP connection; concurrent stream count remains per connection. No increased default upstream start quota. No resume cursor. Offline provider fixture exports actual multiplexed SSE bytes. This is quote display, not trades or certified coverage.

## Owner-scoped trade epochs (offline)

TradeEpochOwner admits one acknowledged diagnostic producer at a time, issuing an unpredictable 128-bit StreamID and monotonically increasing epoch. A replacement requires explicit disconnect of the previous owner. Producer operations use opaque lease identity; stale callbacks cannot mutate or disconnect a replacement. Disconnect/Close and apply/seed failures revoke the old Handoff, cancel in-flight seed IO, and wake bound SSE readers for a final revoked frame; old HTTP handlers remain bound to revoked state, never a replacement. No provider is constructed, subscribed, or retried. Routes remain unmounted. Seed loading now advances the stream clock to its cutoff before IO, and exact duplicate trade batches still validate the clock and sticky revocation without reapplying volume. Tests cover old HTTP/SSE, new epoch isolation, seed cancellation, duplicate-after-failure and seed cutoff regression. This owner is single-slot diagnostic infrastructure, not a production multi-symbol Trades registry; callers must still prove trade identity/eligibility and coverage externally. 

Handler pair creation is single-use per epoch (after successful construction). This prevents independent SSE handler factories from each allocating a reader slot for the same producer. Disconnect wakes a waiting reader promptly; an already in-flight frame/write is not retractable. The terminal revoked frame is best effort under the bounded transport deadline; clients must also clear on EOF/cancellation. No production mount.

Owner-bound wire fixture TestOpenBarOwnedEpochSSEContract exports two real authenticated SSE sessions with independent random IDs, increasing epochs, distinct minute boundaries and volumes, stale callback rejection and final revoked frame/EOF. No provider contact. OpenBar consumes both sessions, rejects mixing identities within one session and never carries old volume into the next epoch.

## Offline producer ACK adapter

TradeProducer reserves one opaque attempt before ACK; only an explicit successful Acknowledge creates a new owner epoch. Unacknowledged, stale or pre-ACK receipt callbacks cannot execute conversion or mutate aggregation. Conversion receives its original attempt, and a malformed post-ACK batch or receipt mismatch revokes the epoch. End consumes the attempt on failed subscribe/disconnect/reconnect notification; a replacement requires its own explicit ACK and fresh seed boundary. A configurable 1..32 attempt lifetime cap counts failed attempts too. No automatic reconnect, provider call, route mount or execution identity certification. The SDK-shaped ingestCandidateTrade helper only delegates conversion; never registered with a live client. Actual SDK callback provenance and ACK semantics still need validation. Tests cover pre-ACK/delayed receipts, stale callbacks, independent epoch volume, malformed conversion, attempt cap and old HTTP revocation.

The producer integration tests also exercise cancellation of an in-flight historical seed across replacement, and actual pinned-SDK PushTrade-shaped objects through ingestCandidateTrade. An old nil/malformed SDK callback is rejected before conversion; a malformed current callback revokes the current attempt. These tests use no network or SDK client.

## Stable offline producer route

TradeProducer.NewRouter reserves one fixed-path diagnostic HTTP/SSE router before the first attempt; direct per-attempt Handler creation is mutually exclusive. Authenticate and validate exact symbol/path/query before selecting the currently ACKed epoch. No acknowledged producer returns HTTP 503, capacity 429, no resume. Each request captures one handler pair under producer lock and releases the lock before IO. Old SSE ends with its original revoked identity, new requests may see a replacement; one global SSE slot spans epochs and two concurrent snapshot reads are permitted. Router selection never starts a subscription. Tests use one actual loopback server across two attempts, verify pending/closed 503, auth/query rejection, concurrent SSE 429, old revocation and fresh volume. Not mounted in live/main.go; actual SDK callback identity and trade eligibility remain unverified.

The existing cross-repository owned-epoch SSE transcript is now generated through a single fixed ProducerRouter URL across two explicit producer ACKs, including unavailable checks during pending and disconnected phases. OpenBar's existing strict decoder continues to consume the actual transcript and reject mixed epochs; its expected wire format is unchanged.

## Extended trade-probe lifecycle evidence

Pinned SDK v0.33.0 quote/core.go invokes resubscribe before OnReconnect(bool), with isFirstPush=true during resubscribe; bool reports success of that SDK operation, not connection provenance. trade-probe retains default stop on hook. Optional -observe-reconnect permits diagnostic-only observation for at most 10 seconds after the first successful post-ACK hook, under the original 120s/256 batch limits; second hook or failed hook stops. No application-triggered disconnect/retry. The report adds bounded local callback/ACK/hook/close timeline (relative ms, batch ordinal, sequence, no price/size or credentials), entry-time versus lock-order phase, delayed pre-ACK and after-hook counters, and close outcome. Hook phase is not transport generation; generation/identity/coverage remain uncertified. Empty trade type is now reported as empty, not asserted regular; zero prices rejected. SDK auto resubscribe may issue requests internally, even before the hook. Local run with existing OAuth and exclusive owner/port: go run . trade-probe -allow-provider -symbol AAPL.US -duration 120s -max-batches 256 -observe-reconnect. Do not deliberately disconnect a production Hub or alter network configuration; absence of a naturally observed hook is inconclusive. Raw trade records are not persisted; report contains diagnostic sequences only. Tests use synthetic SDK callbacks.
