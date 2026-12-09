# Verified raw quote profile SDK extension

The public v0.33.0 SDK loses provider package names, descriptions, validity
dates and market warnings. Its nested Limit/Burst fields do not exist in
the upstream package protobuf. The default V3 **deployment build** now uses
the audited extension from this directory. No fork, new SDK version, or
network-sourced patch is required.

`deploy/v3/build-live.py` materializes a checksum-verified copy of the
pinned SDK, checks exact source anchors, and adds explicit profile mapping
and two methods: RawQuoteProfile (no I/O, detached original startup
response) and RefreshQuoteProfile (existing WS client only; no lazy dial).
The temporary modfile uses absolute local replacements and the source
patch digest is recorded in the executable's version output.

Build and test from a trusted checkout with Go 1.24 and Python 3:

```sh
python3 deploy/v3/build-live.py test
python3 deploy/v3/build-live.py build /absolute/new-hub --target linux/amd64
bash deploy/v3/build-candidates.sh /absolute/new-output-directory
python3 deploy/v3/verify-candidates.py /absolute/new-output-directory "$(git rev-parse HEAD)"
```

The legacy build.sh/test.sh entry points here delegate to the same builder.
All three platform source installers use this builder; the ordinary
longbridge-hub-v3-alpha-candidates artifact contains the four enhanced
executables. The separate profile artifact is no longer generated.
Build errors never fall back to the stock SDK. The original module cache
and tracked go.mod/go.sum are not patched. Raw go build/go run from live
remain unpatched developer-only compatibility paths; stock binaries report
profile_extension=false and cannot refresh. Previously trusted stock
binaries remain eligible for explicit compatible rollback.

This is still a development dependency integration, not a stable release
or signature. Real provider, native scheduler, and mandatory native macOS
release gates remain. Re-evaluate or remove the extension if the official
SDK exposes equivalent methods. Do not change the SDK checksum or patch
anchors independently of an audited SDK update.

Native isolation patch also removes SDK import-time dotenv autoload and adds
production-only load-only OAuth with an explicit bounded instance HTTP client
and pinned cache path. Refresh uses that client even when the host sets
http.DefaultClient or oauth2.HTTPClient in a request context. Legacy CLI OAuth
behavior is unchanged except implicit .env autoload is removed in verified
builds (use managed hub.env or explicit exported variables). Native factory
is not enabled until WS/reconnect isolation is verified.

The same verified builder now checks the pinned Protocol go/v0.5.0 module
and adds an explicit per-client WebSocket proxy option. The option travels
with DialOptions through the existing reconnect path; omitted option
preserves CLI behavior, explicit nil means direct. No global dialer registry
mutation. The offline CONNECT fixture checks two independent proxy instances,
reused dial options and explicit direct mode. Reconnect shutdown and full
SDK factory integration remain separate gates.

The instance transport constructor in live/runtime never uses ambient proxy
settings, and the patched SDK HTTP client has an opt-in quiet mode that
bypasses global SDK debug logging. Quote error logging uses its own logger
when instance WS proxy selection is explicit. Legacy logging is preserved.

P3 reconnect candidate adds an explicit protocol lifetime option and a joined
reconnect scheduler. Initial authentication gates reconnect admission;
retry delay, reconnect dial and protocol auth requests observe cancellation.
Close cancels and joins tracked reconnect/keepalive work. Synthetic tests
cover pending/duplicate admission and blocked reconnect cancellation. This
option is deliberately not wired to the quote factory yet: OTP lifetime,
WS reader/writer/packet draining, callback synchronization and actual
socket reconnect fixtures must pass before authorized native startup.

The opt-in native WebSocket implementation now uses stop-only signals,
bounded queues, joined reader/writer/dispatch/lifetime workers and receiver
registration before sending. Remote socket failure cancels request waiters;
explicit Close discards queued packets and joins active callbacks before
replacement or shutdown. Local WebSocket tests exercise immediate responses
and a deliberately blocked push callback. Quote factory wiring and real
reconnect/auth fixtures remain separate gates. Legacy socket behavior is
unchanged unless the native lifetime option is selected.

Native quote constructor candidate: NewHubCachedQuote uses the explicit
load-only OAuth cache and bounded instance HTTP client, production endpoints,
quiet instance logger, fixed WS transport and owner context. Startup dial,
OTP, profile query and resubscription use that context; Close releases wsMu
before joining protocol workers. Offline fixtures exercise cancelled OTP and
preflight. The Hub public Native entry is still not enabled.

The verified builder selects hub_native_sdk for Hub builds and internal
integration tests. The corresponding provider factory binds directly to
NewHubCachedQuote; a stock developer build refuses isolated startup, and
selecting the tag against a stock SDK fails at compile time. No existing
composition root selects the new factory yet.

An authenticated local WS fixture now exercises two distinct reconnect paths
(session resume and expired-session OTP reauthentication), including cached
startup profile, explicit refresh, initial subscribe/push, server disconnect,
resubscribe/push, post-reconnect quote pull, wire request counts and shutdown.
These tests use synthetic credentials and loopback endpoints only. They do
not establish live account entitlements or provider behavior.
