# P2 production trade transport boundary

The V2 server's candlestick subscription is backed by quote/trade WS plus
the V2 candlestick aggregator (main c823e8e, hub/upstream_longbridge.go
SubscribeCandlesticks and hub/candlestick_agg.go). Do not describe it as
upstream native candle push. The V3 pinned SDK audit does not establish
native candle push support.

This increment adds Native Engine.DesktopTrades and an optional
DesktopTradeProvider boundary. It shares the existing quote service budget
and Engine lifetime; it does not use the history store, research epoch or
factor records. Exact trade fields are shared with the existing diagnostic
batch model. This is not an OHLCV stream and does not claim realtime
entitlement, upstream sequence continuity, trade eligibility or completeness.

The real Longbridge provider does not yet implement the optional interface.
It must return unsupported until the SDK adapter is wired and tested.
The next increment must bind one owner-controlled OnTrade dispatcher, explicit
subscription ACK, generation fencing, unsubscribe and reconnect/overflow
invalidation. A subscription retry needs a new generation and provider
history reconciliation. Do not reuse a reconnect callback as an ACK.
Then port/reuse the V2 aggregator's session, volume, trade eligibility and
correction semantics and verify against authorized market data.

Synthetic contract tests cover admission, validation, detachment, cancellation,
unsupported providers and a stream ending without continuity. No production
default, OpenBar pin or release is changed by this increment.
