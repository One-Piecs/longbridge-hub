# V3 network options (development candidate)

Default remains HTTP 127.0.0.1:44131. Use the platform's private hub.env;
run offline doctor then restart. No proxy or LAN key is needed by default.

## Upstream proxy

```ini
LB_HUB_SOCKS5_PROXY=socks5://127.0.0.1:1080
```

The V2 aliases LB_HUB_SOCKS5_PROXY and LB_HUB_UPSTREAM_PROXY are supported.
Bare host:port and socks5h normalize to socks5; the general key also allows
HTTP CONNECT proxy URLs (http://). HTTPS-to-proxy URLs are rejected because the pinned WebSocket implementation cannot use them. If both are set they must normalize identically.
Use a DNS or IPv4 proxy host with explicit port and, optionally, simple
alphanumeric/._- username and password. No path/query/fragment, IPv6 or
arbitrary credential syntax in this revision. Keep config private. Doctor
reports only a boolean, never the proxy URL or credentials.

Explicit proxy mode injects the SDK HTTP client, sets SDK WebSocket proxy
environment before first use, and routes OAuth registration/code exchange/
refresh through a proxy client. It clears NO_PROXY for this process and
refuses a cached conflicting proxy or non-HTTPS/WSS SDK endpoint. The
browser authorization page itself uses the browser's network settings;
the local callback and Hub status are not proxied. Empty managed proxy
keys preserve the SDK's existing behavior (environment HTTP proxy may
still apply to registration, refresh or WS). No automatic direct fallback.
Trade probe honors the same environment keys. Local mock SOCKS tests are
not real upstream or reconnect acceptance. The SDK may emit its own logs;
keep logs private.

## Optional LAN listener

```ini
LB_HUB_LAN_LISTEN=192.168.4.5:44431
LB_HUB_LAN_CIDR=192.168.4.0/24
LB_HUB_LAN_TOKEN=REPLACE_WITH_INDEPENDENT_RANDOM_TOKEN
LB_HUB_LAN_CERT=/absolute/path/server-chain.pem
LB_HUB_LAN_KEY=/absolute/path/server-key.pem
```

All five fields are required together. Generate an independent token
(at least 32 characters, e.g. openssl rand -hex 32); do not use the local
Hub or factor-admin token. Choose an actual private IPv4 interface and
a canonical RFC1918 client CIDR, ideally a single client /32. Public,
wildcard, loopback and IPv6 listener addresses are rejected. Use TLS 1.2+
with a current certificate containing the listener IP as an IP SAN and
a private key readable only by the installed user (Windows: verify ACL).
No automatic certificate issuance/rotation. Linux wrapper uses simple
literal env values: place TLS files in paths without spaces/escaping.
Install a trusted CA on the client or explicitly configure its CA file.
Never disable certificate validation. Restrict the host firewall as well.
No reverse proxy trust or forwarding header support.

The fixed loopback listener and owner lock remain the single local service
gate, even when a second TLS listener is enabled. The LAN address must
bind before provider initialization. Every remote request, including
health, requires the LAN token and an allowed actual transport peer.
Only allowlisted GET market/cache/status/SSE/revision WebSocket and quality
routes are forwarded to the same handlers; sync POST and factor import/admin
are denied. Read access may consume existing quote/history budgets and
exposes market data: grant it only to authorized users under retention and
distribution rights. This is not multi-tenant authorization or a public
Internet service. Automatic local service checks still use loopback.
Do not proxy the local listener externally. Real LAN, OAuth, proxy server
and provider acceptance remain required.

### Local market permission diagnostics

Bare GET /health stays the existing liveness response. An authenticated
GET /health?permissions=1 with the local Hub token reports SDK startup
quote profile metadata (quote level, package and market keys, reported
subscription and history limits). This is a cached observation, not a
current provider probe or per-symbol access test. In auth_required mode
or HTTP-only/unknown profile mode, permissions are explicitly unavailable.
Stock SDK v0.33.0 does not expose package validity dates or descriptive names;
its package/market Limit and Burst fields do not correspond to the upstream
protobuf and are not returned. Empty lists and zero top-level limits do not
prove absent rights. Default V3 deployment builds use the verified raw-profile
extension and support complete provider-reported package/market fields and
POST /v3/permissions/refresh on the existing WS client, at most one attempt
per minute, no application retry or new connection. Raw go build/go run
developer binaries and older stock builds report refresh unavailable (501). GET health never triggers refresh. LAN access is denied. Member ID and
credentials are never returned. Only the local owner may request this
view; LAN readers cannot access detailed account permission metadata.

After successful managed OAuth and restart, all three service wrappers
print the cached permission diagnostic on a best-effort basis. This is
not an additional authorization or readiness gate. Run independently:
`longbridge-hub-v3 permissions --env-file ABS_PATH`.
Exit 0 means profile reported, 2 means unknown or auth_required, 1 means
invalid/unavailable response. No provider request or token on argv.

### Explicit individual-stock quote access probe

POST /v3/permissions/probe?symbol=AAPL.US (empty body, local token) uses the
existing WS quote context and shared quote pull budget, with a five-second
request deadline. No subscription or historical request. HTTP SDK mode is
unsupported because its retry behavior is not a single WS request. Result
quote_access_observed means a positive timestamped quote was returned;
permission_denied means the explicit provider quote-permission error;
symbol_not_found means the explicit provider unknown-security error;
unknown includes empty/mismatched response and transport failure. No quote
price or raw upstream error is exposed. It never establishes realtime,
streaming or history entitlement. Not admitted on the LAN listener.

### Explicit OpenBar-managed child owner (development)

serve-child --env-file ABS_PATH is a dedicated parent-pipe protocol, not
an interactive command. It accepts only the standard installed V3 config
and owner directory, refuses a pending upgrade and LAN settings, and uses
an independent ephemeral local token received via stdin. EOF cancels the
child; the fixed 44131 listener and data lock still precede SDK startup.
No OAuth registration or config modification. Stop and disable all
competing standalone/V2 owners before explicitly selecting this mode.
This does not prove cross-host or arbitrary V2 owner exclusion. Parent
must supervise startup and bound shutdown. Native validation remains due.

### Native embedded runtime library (development)

The CLI and host applications now share the Go package
`github.com/One-Piecs/longbridge-hub/v3/live/runtime`. New/LoadConfig are
provider-offline; Start reserves the same data owner lock and fixed loopback
port before invoking a caller-supplied QuoteFactory. Ready means handlers
assembled, not market data ready. Close(ctx) waits for actual resource
release; a timeout does not authorize another owner. No process-global
configuration mutation is performed by the embedded assembly path. LAN
is refused in embedded mode. The existing SDK still requires a truly
instance-isolated factory (HTTP, WS, OAuth, logger, cancellation); an
explicitly authorized client ID without such a factory is rejected.
The previous child protocol remains a frozen compatibility experiment.
