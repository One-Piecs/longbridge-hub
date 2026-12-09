# P2 SDK trade binding (candidate)

The native SDK adapter installs a single OnTrade dispatcher on the existing
isolated QuoteContext. It obtains an explicit no-first-push TRADE subscribe
ACK, then admits batches on a bounded per-symbol queue. The provider's
socket close signal invalidates the lease on disconnect or overflow; the
SDK quote subscription ledger does not auto-restore caller-owned trades.
A new stream must acquire a fresh socket epoch and explicitly subscribe.
Quote and trade subtype intent remain independent.

Malformed pushes and queue overflow revoke leases. Cleanup owns the symbol
until its bounded unsubscribe returns; ambiguous cleanup is recorded and
must be reconciled before a new attempt for that symbol. This does not
assert that the provider cannot replay or delay trades across same-socket
subscriptions. Trade completeness, batch sequence ordering, event-time
eligibility and history overlap must be verified at the candle layer.

The stock SDK build deliberately lacks the optional production interface.
No additional upstream connection, persistent cache, factor registration
or research epoch is required. This candidate is not wired into OpenBar
charts yet. Unit tests exercise ACK fencing, disconnect and overflow;
patched SDK fixtures exercise socket identity and explicit subscription
across reconnect. Real account entitlement and market-data acceptance
remain outstanding.
