# Native Engine (P3 preview)

Import `github.com/One-Piecs/longbridge-hub/v3/native`. The public API is
transport-free and single-use. New validates configuration offline;
Start owns its context until Close/Done. A deadline on Close does not
imply the provider or data owner has been released.

This commit deliberately enables only the auth-required offline path.
Nonempty ClientID fails closed until authorized SDK integration is accepted.
The production factory will use the shared OS user owner location and
explicit instance configuration. The internal test seam is not exported.

Public operations share the Engine session and its admission/budgets.
Persistent history requires explicit RetentionAllowed and an opaque scope.
HistoryView and SyncHistory currently cover raw history only; cursor,
factor, audit, count-history and parity contracts are subsequent tasks.
No listener, bearer token, subprocess, raw store or SDK handle is exposed.
Stream callbacks must return on cancellation and cannot synchronously
wait for their own Engine to close.
