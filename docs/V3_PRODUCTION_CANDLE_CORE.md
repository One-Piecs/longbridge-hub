# Production candlestick core: V2 behavior port

Source: V2 main c823e8e82ad5f812e193132d989f9336b4bc1c2d,
hub/candlestick_agg.go and hub/candlestick_agg_test.go. The production core
is copied intact into internal/candleagg, changing only the package name
and adding provenance. Its minimal legacy types and timestamp helpers
are local to this internal package, with a small owner-facing API.

This is the first production aggregation port, not an additional
production/research-specific formula. In particular it retains V2
trade-type price/volume masks, index quote paths, daily quote paths,
session buckets and half days, 23/5 transition, provisional tails,
late revisions and discontinuity invalidation. Original unit tests are
ported, with additional trade-type and 23/5 boundary tests.

Next integration must connect the shared native trade and quote owner,
fetch calendar and board metadata, isolate incompatible series keys
(including RTH/ETH and adjustment basis), reconcile history and live
overlap, and map ambiguity/local finality to V3 quality. V2 timestamps
are seconds and display values float64; do not cast the V3 durable
decimal research data into this legacy display type for persistence.
Do not treat local confirmed status as authoritative provider repair.
No storage or factor record is required for desktop display. The
existing V3 realtime package remains a diagnostic/research primitive
until the production/research ownership and precision contract is
unified; it must not be mounted as a second production feed.

The port is not yet connected to Engine.DesktopCandles or OpenBar.
No change to default route or release pin is made here.
