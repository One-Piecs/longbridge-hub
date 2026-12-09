# V3 shared native runtime

Import github.com/One-Piecs/longbridge-hub/v3/live/runtime. The CLI remains
at the live module root. Runtime assembly is shared; HTTP/SSE/WS routes,
Market V6, Factor V1, quote and history budgets are unchanged.

Public contract:
- LoadConfig(path) reads and validates an existing managed config.
- New(Config) copies explicit managed values; it never opens provider/DB.
- Start(lifetimeContext) starts a single-use runtime and waits for handler
  assembly or an error. Ready/Status do not establish market entitlement.
- Done closes only after shutdown and owner-lock release.
- Close(ctx) cancels and waits; deadline failure is not permission to start
  a replacement. The caller owns the lifetime context.

The quote factory is called only after the owner lock and loopback port
are acquired. For now it must be injected for authorized embedded use and
must use its own HTTP/WS/OAuth configuration. Nil factory + empty ClientID
is a useful offline auth_required service. No automatic interactive OAuth,
LAN listener, process environment writes or default-client replacement in
the embedding path. Do not pass the CLI-only factory to an embedded host.
The stock SDK still has global configuration/logger/proxy behavior, so
production authorized embedding is gated on the isolated SDK factory.

The standalone command remains compatible; CLI proxy and authorization
behavior stay explicitly in CLI-only code. Existing API authentication and
fixed port are retained. Stop/disable all competing local/V2/remote owners.
This is not an account-wide lock.

Test: cd live && go test -race ./runtime

The service stops accepting requests before shutdown and explicitly drains
active handlers (including hijacked WebSocket handlers) before releasing
persistence, SDK and owner resources. A stuck handler/factory may delay
Close: the runtime retains ownership rather than falsely report success.
Tests exercise actual HTTP readiness, offline SQLite startup/reopen,
competing owner rejection and cancellation during blocked initialization.
