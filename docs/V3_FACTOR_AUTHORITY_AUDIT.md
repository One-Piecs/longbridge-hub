# Longbridge SDK factor authority audit

Pinned Go SDK: longbridge/openapi-go v0.31.0.
quote/context.go exposes raw and forward-adjusted candles, but not a
registered factor series. fundamental/context.go exposes CorpAction
(GET /v1/quote/company-act), Dividend and DividendDetail. The corresponding
fundamental/types.go action and dividend items contain IDs, dates, action
codes/descriptions and related presentation fields, not a complete
versioned cumulative price multiplier schedule. The macroeconomic
AdjustmentFactor field is not a security forward-adjustment factor.
Official reference:
https://open.longbridge.com/docs/api/corporate_actions
https://open.longbridge.com/zh-CN/docs/api/dividends
https://open.longbridge.com/docs/quote/pull/history-candlestick

No authoritative factor endpoint or historical availability guarantee was
established by this audit. Corporate-action descriptions and price ratios
are not sufficient evidence of exact Longbridge forward factors. Do not
infer a factor of one from an empty response, parse display text as a
contract, or compute an exact factor from rounded adjusted/raw candles.
An independently established FactorSet remains required. No live SDK
request, credentials, entitlement or quota used by this audit.

## Cross-repository synthetic contract

persist/TestOpenBarWireContract exercises actual SQLite registration and
market commits plus historyapi.NewWithFactors, snapshot and revisions.
Optionally set HUB_SYNTHETIC_CONTRACT_OUT to an absolute temporary file path
to export exact HTTP response strings and the factor digest for consumer
CI. The fixture is synthetic and contains no live market data. The consumer
must pin the producing commit and validate the actual bytes, rather than
regenerate expected responses locally. The test is also run by existing
persist CI without exporting anything by default.
