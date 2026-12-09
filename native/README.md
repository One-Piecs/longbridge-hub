# Native Engine (P3 preview)

Import `github.com/One-Piecs/longbridge-hub/v3/native`. The public API is
transport-free and single-use. New validates configuration offline;
Start owns its context until Close/Done. A deadline on Close does not
imply the provider or data owner has been released.

An empty ClientID starts the offline auth-required path. A nonempty ClientID
requires the checksum-verified SDK build with hub_native_sdk. Stock builds
return ErrAuthorizedUnavailable; a missing, unsafe or expired private token
cache in a verified build reports auth_required from Start, with no browser
or provider I/O. The factory runs only under the shared OS user/data owner
locks and captures the same home for the cache. Proxy choice is explicit.
The internal test seam is not exported. This is a development API, not
live-account or release certification.

Public operations share the Engine session and its admission/budgets.
Persistent history requires explicit RetentionAllowed and an opaque scope.
HistoryView and SyncHistory cover raw history. HistorySnapshot pins a commit;
HistoryRevisions resumes after a dataset/database-specific typed cursor;
HistoryRepairs reads current repair diagnostics. Factors selects an existing
read-only registered factor record for the configured source. Cursor errors
are explicit, and factor reads are bounded. Audit, count-history, factor
writes and full transport parity remain subsequent tasks.
No listener, bearer token, subprocess, raw store or SDK handle is exposed.
Stream callbacks must return on cancellation and cannot synchronously
wait for their own Engine to close.

The development integration suite covers the occupied legacy port, host
global preservation, real cross-process HTTP/Native owner exclusion, and
SQLite reopening with pinned snapshots and revision cursors. The test-only
child process is a competing HTTP owner, not a Native startup dependency.

P4 adds HistorySyncPlan, SyncHistoryWithPriority, ProbePermission and
QuoteBudget. Both adapters share market identity/range/snapshot limits and
cache-only planning. Native history sync uses the same 30-second per-call
deadline as HTTP. Priority is explicit; local budgets are not entitlements.

AuditHistory uses the same explicitly versioned diagnostic calendar and
cache-only audit implementation as HTTP. Factor validation, causal selection,
projection and payload bounds are shared, with a single factor registry read
admission lane per History owner. No factor writes are exposed in Native.

HTTP and Native fixture checks compare pinned snapshot cursors, revision
handoff, calendar audit and factor payload identity/digest. These are
offline contract tests, not live market validation.

StreamHistoryRevisions offers bounded synchronous revision consumption;
return nil from the callback only after processing a page. Persist the
applied typed cursor on the client. The shared owner limits SSE, WS and
Native revision sessions together. Callback cancellation is mandatory.

CompatDateHistory projects the existing V2 date-only cache-v3 contract using
shared exchange-local date and candle conversion rules. It never falls back
to upstream or offset history. HTTP retains its wire field names and status
mapping. A typed Native call requires an explicit count.

Capabilities returns the shared deployment capability schema with Native-specific
route names, no I/O and no private configuration. Auth-required sessions
advertise no market routes; certification and automatic fallback are false.
The legacy HTTP provider_kline route is intentionally not exposed by Native.

AuthorizeDesktop is an explicit fresh production OAuth registration and
browser authorization API for desktop applications. Close the old Engine
first. The per-user provider lock covers registration and the transient
loopback PKCE callback; no market listener or token is returned. A stock
SDK build rejects the operation. Never log the authorization URL.

Native cached startup now accepts expired access tokens with a refresh grant
and makes a bounded refresh before quote initialization; invalid_grant is
auth_required, transient errors are startup failures, neither starts a
browser. ExpectedMemberID checks the authenticated raw quote profile before
History opens. ResolveDesktopMember is an explicit owner-locked identity
probe without a database. Real-account identity stability across fresh
OAuth grants remains to be verified; unbound old caches must not be
silently attributed to a member.

### Active chart minute refresh

`RefreshMinute(ctx, symbol, calendarVersion)` runs one bounded regular-session
history refresh against the same persistent quota and coalescer as SyncHistory.
The calendar version must be explicit; closed/unknown days perform no fetch.
This is provider history reconciliation, not native candlestick push, and
never generates OHLCV from quote samples. No worker is started by the API.

DesktopCandles is a separate nonpersistent Native display API. It uses the
same isolated provider connection with explicit regular/all session and
provider forward adjustment, bounded recent/offset admission lanes. It
never writes the research store. Provider candle finality and realtime
entitlement remain unknown; trade-driven streaming is not implemented here.

Native SDK reconnect prerequisite: remember a union of acknowledged quote
and trade subtypes per symbol; partial acknowledged unsubscribe removes
only its subtype. Existing authenticated loopback resume/reauth test now
checks quote then trade subscription, both restored after reconnect, and
partial trade unsubscribe retaining quote. This is transport state only;
it does not enable production trade aggregation or claim continuity.
