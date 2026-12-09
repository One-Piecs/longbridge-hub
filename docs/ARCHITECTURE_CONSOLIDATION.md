# V3 architecture consolidation

Decision: one Go module, shared native engine, modular monolith, separate
transport adapters. This is not a V4 data rewrite.

## P0 baseline

- Hub source: 7477e7eece13ce26d19ed76c8b345840c118a3a8
- OpenBar source: d5b38c8a81e40b6bcdf1e1ed4cc2f3c6ff4abb36
- Hub development and installer gates: 48225445770 / 48225445771 (8 jobs passed).
- Market schema 6, factor schema 1; V3 HTTP/WS/SSE and permission contracts unchanged.
- Root + live + persist modules previously used two local replacements from live
  and one from persist. All root/persist checksum entries are present in live/go.sum.
- Package import paths stay identical in P1. Existing commands retain their paths
  and executable identity, including the /live main package.
- SDK and protocol pins remain v0.33.0 / go/v0.5.0; Go minimum 1.24.0,
  already required by live. Verified SDK patch builds still use isolated temporary
  external dependency replacements, not repository-local module replacements.

## Stages

P0: baseline source, schemas, CI, and actual Go package dependency inventory.
P1: root module, root test/build gate, source installer and builder compatibility.
P2: separate provider, config, CLI, permissions, diagnostics and persistence assembly.
P3: Native Engine independent of network listener/token, isolated SDK lifecycle.
P4: shared market service contract for Native and HTTP/WS/SSE.
P5: OpenBar adapter consolidation. P6: deployment/doc/CLI consolidation.
P7: compatibility cleanup, actual-account, native desktop, formal release gates.

The architecture inventory in tools/architecture/check-module.py is executed by CI.
It records the real imports from go list, including the former nested modules,
and rejects nested tracked module files and tracked replace directives.
It is a structural gate, not a claim that the target dependency layering is
already achieved. Future stages should add explicit forbidden-import rules.

P1 deliberately does not move package directories, alter SDK behavior, change
database formats, or remove old commands. This preserves existing wire fixtures,
deployment tools, and external import paths. Main command relocation and
adapter extraction follow separately. Native authorization is not enabled.

P1 Linux CI compares the real production and test internal import edges
against the exact three-module baseline using a detached temporary worktree.
It uploads the JSON package graph only if the package set and edges are
identical. Future P2 intentionally changes this graph and must update the
comparison to a reviewed boundary policy rather than retain equality forever.

## P2 first extraction

Config syntax, private file loading and installed-path resolution move to
internal/config. Semantic validation remains in runtime for now. Upstream
proxy parsing and HTTP client construction move to internal/provider/longbridge;
CLI global proxy application remains explicitly in runtime. HTTP admission,
cancellation and draining move to internal/transport/httpapi. Compatibility
wrappers preserve existing callers and tests. CI replaces the P1 graph-equality
step with current graph export and forbidden direct production import checks.
The extracted leaves must not import other repository packages; core may not
import runtime, CLI or the new provider/transport adapters. This is not yet
a complete architecture DAG or an HTTP-independent Engine.

P2 permission split: internal/entitlement holds detached snapshots and
refresh admission with typed errors (no SDK or HTTP imports); provider
maps SDK startup/raw profiles, HTTP adapter maps service errors to the
existing 501/429/502 wire responses. The runtime remains the assembly
caller, with the original cross-repository fixture entry. Snapshot reads
and construction detach nested collections and pointer fields. Direct
service tests verify concurrent refresh admission and alias isolation.

P2 diagnostics split: bounded local status/permissions reads and immutable
SQLite schema/identity preflight move to internal/diagnostics. The runtime
continues to validate configuration before delegating; CLI exit codes and
wire responses stay compatible. The doctor does not acquire an owner lock
or certify readiness; the caller must ensure database quiescence.

P2 CLI split: internal/cli dispatches the existing commands through explicit
operation callbacks, arguments and streams. It does not import runtime,
SDK or storage and does not call os.Exit. The process entry still owns
signal handling and exit. Command matrix tests cover old and new aliases,
invalid arguments, exit codes and schema output. No production entry path
relocation yet; deployment build identity remains /live.

P2 provider extraction moves quote pull/push, subscription, date-history,
forward capture, trading-calendar mapping and cached OAuth loading into
internal/provider/longbridge. Runtime owns assembly only; SDK-specific
mapping tests still exercise the same provider and their opt-in live smoke
paths remain in runtime. Legacy OAuth cache loading is not the isolated
native factory and remains subject to the SDK lifecycle gate.

P2 persistence assembly: internal/engine.History owns the store, guarded
source, historysync engine/coalescer and optional factor registry. It has no
HTTP or provider imports, no bearer token, and accepts a caller-owned context
and source. The existing runtime retains authorization and owner exclusion.
The HTTP history adapter borrows resources; a single idempotent Close drains
flights and closes both stores before returning. Existing wire routes and
budgets remain unchanged. This is a resource boundary, not yet the public
transport-independent Engine API.

P2 typed policies: quote limits, persistence opt-in and local budgets, and
minute refresh target validation now live in internal/config and depend on
core types rather than historyapi.Config. The shared factor admin token
rule is extracted to internal/authpolicy; the public historyapi validator
remains compatible. Runtime translates validated history policy into legacy
HTTP adapter config. Native Engine will receive policies without requiring
HTTP tokens; this legacy config parser still requires them as before.

## P3 shared session assembly (first stage)

internal/engine.Run owns the data-directory lock, provider connection,
market Hub, permissions, persistent resources, supervisor and optional
minute worker. The HTTP composition root supplies a prepare callback to
reserve the fixed port/LAN listener before provider startup and a blocking
adapter callback that drains requests before returning. A nil prepare is
transport-independent; synthetic tests use this without a listener or
bearer token. Session handles are borrowed internally only, not a public
native market API. Direct quote admission/limits, cross-directory owner
exclusion, isolated SDK initialization and reconnect cancellation remain
required before exposing authorized native mode. Legacy HTTP CLI remains
unchanged. No database or protocol migration.

P3 quote admission: hub.QuoteService owns the same rolling pull budget,
probe admission, per-symbol stream churn, concurrency and stream lifetime
for direct callers and HTTP handlers. Engine constructs exactly one service
per active session, and HTTP borrows it. No new public native owner is
exposed yet; shared service lifetime/drain and history API parity remain.

P3 quote lifecycle: the shared admission service binds each admitted call
to its Engine lifetime, cancels and rejects work during shutdown, and waits
for actual provider return and stream cleanup before resource release.
A direct synthetic blocked pull verifies cancellation, late-admission
rejection, and that drain cannot complete before the upstream call returns.
Legacy count-history and raw history/permission handles still require
adapter-level draining. Native API exposure remains gated.

P3 history admission: a typed HistoryService binds cache views, coverage,
snapshot/event cursors, repair reads and explicit fills to the owner identity
and History lifetime. HTTP borrows the same admission, store, coalescer and
persistent budget as the internal session facade. Close cancels and drains
admitted service calls before joining coalesced work and closing databases.
Raw factor and candle-quality access remain internal adapter paths; they are
not a public Native API. HTTP wire validation and status mapping stay intact.

P3 permission and factor admission: Session exposes a lifetime-bound
permission facade and waits for admitted refreshes before provider close.
Detached permission reads remain local snapshots. Factor selection and
registration now use a typed facade shared by the HTTP adapter and Session,
with owner dataset/source checks, explicit write authorization and History
lifetime admission. HTTP tokens, input digest validation, concurrency lanes
and wire receipts remain adapter concerns pending P4 contract consolidation.

P3 provider ownership: Engine acquires an independent process-wide provider
admission before factory initialization, plus an OS advisory lock when using
the configured provider directory. The HTTP runtime resolves the default
per-user directory (~/.longbridge-hub-v3-provider); the future authorized
Native entry must use the identical path. Provider admission is retained
through provider Close and factory cleanup. Data-directory ownership and
legacy HTTP port exclusion are unchanged. Synthetic internal sessions can
omit the OS lock, not the process gate. This is cooperating same-user/home
exclusion, not protection against legacy binaries, other OS users, different
home configurations, other hosts or account-wide concurrent access.

P3 SDK isolation (reconnect candidate): the verified pinned protocol patch
adds opt-in lifetime-bound reconnect admission, cancellable retry delay,
joined reconnect/keepalive work and idempotent Close. Legacy callers do not
select this option. Synthetic worker tests are not proof of full socket
shutdown. Quote OTP/constructor lifetime and WS callback/queue draining
remain gates; the authorized Native factory is still disabled.

P3 native WS candidate separates socket worker/queue ownership from the
legacy transport, with close-only cancellation, bounded queues, receiver
registration before send and joining active callbacks before replacement.
The native client uses a fixed WS dialer and explicit proxy selection.
Local socket tests exercise immediate responses and blocked callback drain.
Authorized Native startup remains gated on quote/OTP lifetime and the
actual authenticated reconnect/resubscription fixture.

P3 quote constructor candidate: patched SDK NewHubCachedQuote avoids
config.New and binds production WS initialization, OTP/profile and reconnect
resubscription to the owner context. Close cancels first, marks closed, then
joins without holding wsMu. The builder runs an offline blocked-OTP fixture.
The provider factory and authenticated reconnect/resubscription acceptance
remain gated; no public Native owner is enabled.

P3 isolated provider factory candidate: internal/provider/longbridge exposes
OpenIsolated with explicit home/client ID/proxy, an instance HTTP client and
compile-time binding to the isolated quote constructor. The verified builder
selects hub_native_sdk; stock builds fail closed without fallback. The
factory does not acquire ownership itself and is not yet used by production
composition roots. Missing-cache and host-global isolation tests run in both
stock and verified builds. Authenticated reconnect/resubscribe and public
Native API acceptance remain outstanding.

P3.7 authenticated WS integration fixture covers both valid-session resume
and expired-session reauthentication through the actual patched SDK, with
OTP, startup/refresh profile, subscribe, push, server disconnect, resubscribe,
post-reconnect quote pull and final socket closure. CI acceptance is required
before the production Native composition root is enabled. This is offline
protocol evidence, not a live Longbridge account validation.

P3.8 preview: public native.Config and native.Engine are transport-free,
with single-use Start/Ready/Done/Status/Wait/Close and a private factory seam.
Borrowed calls join before the shared Engine releases resources. Public
quote/stream/permission and raw history methods delegate to shared services;
raw history pins the owner identity and requires explicit retention rights.
Only auth-required offline startup is enabled while authorized SDK acceptance
is pending; nonempty ClientID fails closed. The preview does not expose raw
SDK/storage handles, factor writes, cursor/audit or legacy count history.

P3.8 authorized native composition: native.New captures the same user
home as the provider lock and validates explicit proxy configuration offline.
A nonempty ClientID selects OpenIsolated only with the verified SDK build;
stock builds fail closed. Missing/expired/unsafe cache maps the provider
sentinel to engine.ErrAuthRequired; no upstream connection or database is
created. The factory runs after owner acquisition, reuses the provider for
history/permissions/push and transfers cleanup to engine.Run. Missing-cache
contract is exercised by stock and verified CI, not live authorization.

P3.8 native cursor and factor boundary: HistorySnapshot/HistoryRevisions
reuse the same storage cursor semantics and bounds (31-day default, 730-day
regular daily/weekly/monthly snapshot). HistoryRepairs is a diagnostic page.
Factors reads the owner-configured factor source with a bounded local lane
and causal selection. No raw store, dataset scope override or factor write
API is exposed. Synthetic persistent fixture checks pagination, cursor
identity, read-only factor selection and no upstream calls by reads.

P3.9 integration gate: the external runtime test package exercises the public
Native API while the host owns port 44131, confirms the port stays unbound
when the host releases it, and compares host environment, standard logger
and default HTTP globals. A test-only child runs the real HTTP Runtime to
verify cross-process provider owner exclusion in both directions, with
different data directories and successful handoff after Close. Native history
fixtures reopen the same database and resume the durable cursor/factor record.
Architecture inventory rejects direct listener/process imports in Native and
Engine assembly; provider may use network libraries for outbound I/O. The
installer workflow now includes native and related core path changes.
These are offline tests; no live provider account or formal release is claimed.

## P3 acceptance / P4 first extraction

P3 development baseline ce5a7a4: development 48240736112 and installer
48240736091 passed. Live account and formal native macOS release remain gated.
P4 begins with internal/marketcontract: shared dataset/range/snapshot rules
and cache-only sync plan. HTTP retains its existing parsing, wire and error
mapping. Native adds sync plan, priority sync, quote budget and permission
probe. These are the same underlying admission services, not duplicate
upstream providers. Full HTTP/Native parity and OpenBar integration remain.

P4 shared-session contract fixture drives both the Native facade and actual
HTTP handlers over one Engine session. It compares cache/plan results,
normalization, local quota use, permission snapshot and refresh admission,
and quote pull/probe budget exhaustion. HTTP is exercised with in-memory
requests, never a second provider. This is partial parity evidence, not
full parity for streaming, audit, compatibility or administrative writes.

P4 audit/factor policy extraction: internal/marketcontract owns diagnostic
calendar selection and shared factor validation/causal selection/serialization
bounds. Native exposes AuditHistory; HTTP retains existing status codes and
factor receipt hashing. FactorService wrappers over the same History share
one four-slot registry read lane; the HTTP handler also preserves its local
wire admission for arbitrary reader implementations. No Native factor writes.

P4 fixture extension compares HTTP string snapshot/revision cursors with
Native typed IDs on the same database, validates cross-series rejection,
checks the same bundled calendar audit and compares the registered factor
record plus HTTP payload digest against Native selection. These tests use
synthetic bars, no provider requests for read paths. The native import gate
explicitly permits calendar sentinel aliases.

P4.5 revision transport foundation: common typed event-page validation and
poll wait are shared by Native, HTTP polling, SSE and WS. Production
HistoryService exposes a lifetime-bound eight-slot stream lease shared
across all three streaming facades; legacy arbitrary-reader adapters keep
their existing local slots. Native StreamHistoryRevisions is synchronous,
page-bounded (128 rows, 16 pages, 20 seconds), consumer-acknowledged and
owner-cancelled. No server checkpoint or background producer is introduced.
The test checks shared admission, resume, cancellation and no upstream I/O.

P4.6 extracts cache-v3 date compatibility into marketcontract, preserving
exchange-local inclusive days (DST included), raw provenance, bounds,
truncation and representation checks. Native CompatDateHistory exposes the
same typed result without transport. Cross-adapter fixture checks matching
candles and rejection of truncation. Production HTTP revision constants
also use the shared contract values. No implicit upstream count-history.

P4.7 capability contracts use marketcontract.DescribeDeployment and
DescribeHistory. The existing HTTP wire fields and route ordering stay
unchanged. Native Capabilities is session-aware, does not advertise market
routes for auth_required and labels callback routes explicitly. Shared
schema version and range limits prevent divergence. Nonpersistent HTTP's
legacy provider_kline is intentionally not a Native capability. No release,
coverage, entitlement or automatic-fallback claim is made.

P4.8 quote subscription parity fixture: one synthetic provider, one Native
consumer and one actual HTTP SSE handler share a symbol and receive the same
published event. Both compete for the same stream budget; disconnecting one
consumer does not unsubscribe the remaining consumer. Final cancellation
releases the single upstream subscription. HTTP server exists only in tests.
P4 completion requires passing development and installer CI at the final
revision. P5 build integration and live-account release remain separate.

P4 formatting baseline: 80baed2 is a pure Go 1.24 gofmt commit over all
tracked Go files (178 changed). The formatter verified idempotence and
whitespace before publishing its temporary ref. Development and release
CI now require canonical gofmt on all tracked Go files. The one-shot
formatting workflow is removed after adoption; ordinary CI is read-only.

The Windows formatter gate exposed checkout line-ending differences. Go source
checkout is now explicitly LF through .gitattributes, preserving canonical
source bytes and the same strict gofmt gate on every platform.

Desktop OAuth foundation: Native AuthorizeDesktop holds the same provider
lock, registers a new public client and invokes an explicit isolated SDK
PKCE flow. The SDK's ordinary Native cached Build remains load-only. A fresh
cache is published exclusively, never replacing another client credential.
The callback listener exists only during interactive authorization; no
market listener or history store is opened. Mock registration, callback
state/PKCE, exclusive cache and owner-admission tests precede UI adoption.
