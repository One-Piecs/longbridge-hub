# V3 quote and event process safety budget

The live Hub protects its existing authenticated /v3/quote and /v3/events
routes with one shared process-local sliding-window gate. Invalid or
unauthenticated requests do not reserve a slot; admitted attempts count even
if the provider fails. No retries on behalf of the HTTP caller. Pulls have a
5-second context; SSE sessions expire and release their reference via the
existing Hub unsubscribe/reconcile path. Cleanup is not blocked by quotas.
HTTP output writes are bounded where the response controller supports it.

| Environment | Default |
|---|---|
| LB_HUB_QUOTE_SYMBOLS | 32 |
| LB_HUB_QUOTE_REQUESTS | 6 |
| LB_HUB_QUOTE_CONCURRENT | 1 |
| LB_HUB_QUOTE_WINDOW | 1m |
| LB_HUB_EVENT_STARTS | 8 |
| LB_HUB_EVENT_CONCURRENT | 8 |
| LB_HUB_EVENT_LIFETIME | 5m |

Set quote requests or event starts to 0 to disable that route. Limits are
local process protection, not Longbridge entitlements, not shared with
history quotas, and not durable across restart. A stream start counts per
HTTP session even if the upstream subscription is shared; reconciliation
and cleanup RPCs are not counted. /v3/quote-budget exposes current counts
without provider requests. Cache-only hub-cache does not serve these live
routes. Tests use fake providers only. This does not enable OpenBar SSE yet.
