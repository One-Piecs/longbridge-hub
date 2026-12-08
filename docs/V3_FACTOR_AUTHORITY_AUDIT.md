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

## Online registration (explicit owner administration)

Live persistent Hub may optionally reopen an already initialized factor registry for writes under its existing exclusive owner lock. Set LB_HUB_FACTOR_IMPORT_ALLOWED=1, LB_HUB_FACTOR_ADMIN_TOKEN (distinct 32..256 printable non-space bytes), and the existing LB_HUB_FACTOR_SOURCE. POST /v3/admin/factors/import uses only the separate admin bearer, X-Factor-Import-Permit: 1, X-Factor-Input-SHA256 (exact source bytes), application/json FactorSet. Scope/source/basis and factor source are fixed by owner config. The handler rejects duplicate keys, invalid digest, unsupported identities and conflicting versions; registration uses the existing append-only transaction and idempotent canonical basis. No provider request. The normal reader token cannot import, and the admin token does not grant ordinary reads. hub-cache remains offline/read-only for factors. The initial registry still requires offline trusted import. This is an owner submission mechanism, not proof of factor authority or a factor acquisition service. Never copy the admin token into OpenBar configuration or expose the loopback listener externally. If the response is lost after commit, an explicit identical resubmission returns the same record; no automatic retry.

For online submission use the existing importer with `-hub http://127.0.0.1:44131` instead of `-data DIR`. The admin credential is read only from LB_HUB_FACTOR_ADMIN_TOKEN. All existing -file, -sha256, -scope, -factor-source and -permit-import checks remain; the client verifies the normalized registered record and its exact digest before emitting it. The HTTP client rejects non-loopback addresses, proxies and redirects, and never retries automatically. Do not use both -data and -hub.

The synthetic `TestOpenBarFactorRolloverWireContract` exports actual old/new factor HTTP responses, SQLite snapshots and a subsequent revision. The successor is registered through the separate admin endpoint under the owner lock; the old basis stays readable. The ordinary OpenBar consumer must verify the producer bytes and atomic rollover before release. No provider calls or authority claim.
