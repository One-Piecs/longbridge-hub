# Native production minute stream, initial supported scope

Engine.DesktopCandleStream joins the shared SDK trade dispatcher, provider
history, provider security board and trading calendar to the ported V2
aggregator. No database, factor registration, cache consent or research
checkpoint is involved. The initial capability is USMain, regular, raw
1m only. Unsupported combinations must fail and may use a separate fallback.

The initial history snapshot is emitted immediately. Because history has
no reliable last-execution ID, bootstrap records the next complete minute
after the first received batch. At that boundary, provider history is
pulled again, live-range rows excluded, and history is replaced. Only
post-boundary trades enter the V2 aggregator. This can delay the first
live update by one minute and may leave an unverified history tail. Do
not advertise continuous coverage, authoritative finality or full parity.
Late pre-boundary events are not merged into provider history.

The V2 local close flag is separate from Bar.Confirmed (nil). The
float-derived display bar is not a durable exact-decimal observation.
Calendar failure or an aggregator gap ends the stream; automatic repair,
idle finalization, sequence replay validation, extended sessions,
other markets/periods, quote-driven candles, forward adjustment,
per-series coalescing and OpenBar integration are follow-up work.
