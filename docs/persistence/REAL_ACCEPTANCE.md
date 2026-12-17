# M4d dedicated real-vendor acceptance

CI baseline 551d0f0 / run 49957408517: SQLite ReadRange P95 1.547681ms (1000) and 13.653952ms (10000), HTTP handler P95 2.73542ms, history wire=0; 480 stub subscriptions push P99 32.874us disabled / 31.322us enabled, positive delta 0. All thresholds unchanged. These are synthetic Linux CI numbers.

## Safety

Only run after confirming your Longbridge data license permits local storage and this test. Use one dedicated Hub instance at a time, bound to 127.0.0.1:44131, with an empty dedicated database for cold and the same DB for warm. Do not run two OAuth instances sharing credentials without checking session coexistence and token rotation. Do not point production OpenBar at the test instance. This script never starts/stops Hub, changes credentials, logs tokens, or sends orders. Existing Hub config and OAuth material remain local. No raw candles are exported: only hashes, counts, timestamps, session histograms, latency and selected counters. Review evidence before sharing. Python 3.9+ and America/New_York zoneinfo needed (Windows may need tzdata).

Build the branch locally or use its separately verified test binary:
```sh
go build -o /tmp/longbridge-hub-cache ./cmd/longbridge-hub
```

Use a dedicated local env file with your authorized credentials (never upload it), set:

```dotenv
LB_HUB_HOSTS=127.0.0.1
LB_HUB_PORT=44131
LB_HUB_PERSISTENCE_ENABLED=true
LB_HUB_PERSISTENCE_PATH=/absolute/dedicated-test-path/market.db
LB_HUB_HISTORY_CURSOR_CONTRACT=probed-2026-12-05
```

Start only the dedicated instance using its own env file and your chosen approved authentication setup. Use an actual completed regular trading day with a 15:30 ET bar; not a half day. Example 2026-12-15.

```sh
python3 scripts/persistent-cache-probe.py --confirm-dedicated --phase cold --anchor 2026-12-15T15:30:00 --output cold.json
```

Stop the **test** instance gracefully using its terminal Ctrl-C, then restart it with the same configuration/database, within 24 hours and preferably immediately. Do not delete DB or change account. Run:

```sh
python3 scripts/persistent-cache-probe.py --confirm-dedicated --phase warm --anchor 2026-12-15T15:30:00 --baseline cold.json --output warm.json
```

The token is read from the local environment or prompted without echo. Both runs limit market HTTP requests to 24 (8 history, 8 normal latest, 8 fresh latest), excluding health checks; internal upstream calls may be more or fewer. Stop on HTTP failure/quota/epoch changes; no retries. Do not repeat aggressively. Report cold.json and warm.json only. Cold expects full anchor-aligned page and one history token; warm expects identical normalized row hash, zero history tokens, positive cache-hit delta. MISS means not optimized, not corrupted. Latest compares closed overlaps with fresh vendor responses; changed closed values fail, insufficient overlap is inconclusive. Latest tail merge count is reported, not guaranteed across closures. Fresh must actually reach upstream. PASS is limited to these HTTP checks, not real WS audit or full release. Script cannot independently prove process restart or true empty DB, operator confirms those. A fixed anchor may produce a short page if vendor data unavailable; choose a suitable completed trading day, don't fabricate rows.

Remaining independent gates: real WS subscription/audit under ETH/RTH (existing UnifiedUSSessions opt-in), controlled reconnect and abnormal exit on dedicated instance, native macOS/Windows execution, authorized data retention terms, real ENOSPC, cross-calendar arbitrary gap fill, OpenBar startup measurements. Do not claim release readiness based on probe PASS.

## CI-gated candidate packages
The branch workflow uploads separate macOS arm64, Windows amd64 and Linux amd64 acceptance tar.gz artifacts only after ordinary tests, Race tests (including repeated restart regression), performance gates and cross-build succeed. Each contains the commit-stamped binary, probe, guide, COMMIT and SHA256SUMS. Download through the successful Actions run's Artifacts section; use a new dedicated directory, not the existing installation. No Release/tag or main merge is created. Validate SHA256SUMS before use. On macOS/Linux: tar -xzf <archive>; shasum -a 256 -c SHA256SUMS (or sha256sum -c SHA256SUMS). On Windows use tar.exe and Get-FileHash -Algorithm SHA256, compare each line. Native OS trust prompts/signature policy may apply; these are unsigned development builds, do not disable OS security protections. Check binary version against COMMIT.

When using a downloaded acceptance archive rather than a repository checkout, run `python3 persistent-cache-probe.py` from the extracted directory (remove the `scripts/` prefix in both commands above). Use the included `longbridge-hub-cache` binary; no local Go build is required. On Windows use `longbridge-hub-cache.exe` and `py -3` if appropriate.

## SOXS 5m all latest rejection (real acceptance)
Candidate e5700dd real cold run passed seven history cases and six latest cases. SOXS.US/5m/all latest returned HTTP 502 INVALID_VENDOR_CANDLES; the generic message did not identify a row or invalid field. This patch preserves the exact rejection predicate and adds first invalid row index/time, normalized/raw session, zero-volume/all-zero-OHLC flags and field-reason tags. No raw prices, credential or response body is added. No row is dropped, synthesized, repaired or persisted. Preserve cold.json and its database. Further diagnosis requires a fresh reproduction; do not declare the old case passed or retry full cold collection.

## Closed 5m reconstruction evidence (diagnostic only)
Real operator test: same closed SOXS US 5m identity rejected by latest and offset WS requests with high_below_body; HTTP diagnostic also rejected its page (identity unknown). Exact five native 1m rows present and valid. No raw real quote fixture committed to this public repository. New explicit endpoint /v1/kline/reconstruction-diagnostic?symbol=SOXS.US&datetime=2026-12-16T09:30:00 requires dedicated persistence-enabled config and verified market-local cursor, accepts only closed US RTH 5m anchors. Two bounded low-priority history requests (native count 1, minute count 5), shared history quota guard, no retry, no cache read/write, raw vendor decimal comparison. Output is comparison flags only, not chart bars. Candidate requires exact identity, full minute sequence, matching open/low/close/volume/turnover and isolated native high violation; missing turnover or divergence is inconclusive. Even a candidate is not a verified native bar, not a production repair, not coverage evidence. Original vendor validation unchanged. Check actual evidence before designing an explicit versioned reconstructed-data contract with OpenBar.

CI run 49962095014: new reconstruction test used a generic 301607 message, whereas the existing six-hour guard intentionally requires limit:0. Correct fixture to reproduce limit:0 and add a negative control for generic 301607; unchanged production quota semantics. No package from the failed run.

## Isolate native-data incident from persistence acceptance
Operator's decimal comparison: exact five minutes; open differs; high/low/close/volume/turnover match; native high below native open, not below close; native low valid. This rules out a high-only repair. An open-only discrepancy is evidenced, but auction/filter/aggregation semantics and correct native opening price are not established. Do not silently replace either field. No real OHLCV values are committed. Keep the native latest failure open independently.
The history-only probe scope performs eight fixed-anchor history requests per phase and zero latest requests, avoiding the native latest rejection and cross-test page invalidation. Use the existing verified e1d1934 binary, a separate empty DB path for the independent cold baseline (preserve the previous DB and cold.json), identical account/config for restart, then warm within 24h. Use --history-only for both phases and distinct outputs cold-history.json/warm-history.json. A history-only PASS cannot close the latest-data failure or the complete release gate. Full-scope and history-only baselines are not interchangeable; a failed or incomplete baseline is rejected. No production or SQLite code changes.

## Namespace incident retest
The original history-only cold and warm files are immutable evidence of the namespace miss. New entitlement-keyset/v2 is deliberately incompatible with old cache keys; use a new dedicated empty DB and new output filenames for the two history-only phases, same account and explicit config. No migration of old namespace records. Verify both data hashes and history-wire=0 on warm. If scope still changes, investigate actual account, region, quote level or package keyset (redacted locally), not by bypassing permission checks. No extra upstream diagnosis required before this retest. Native latest defect remains independently open.


## M4d history-only v2 real restart result — 2026-12-17

Operator-reported macOS arm64 acceptance of candidate 2a65b92 (CI 49964778807), dedicated loopback Hub, history-only probe, count 200, fixed market-local anchor 2026-12-15T15:30:00. Both cold and warm terminal reports PASS for all eight cases. Warm PASS in this probe requires exact baseline normalized-data digest equality, full requested count and anchor identity, zero history wire-token delta, and positive persistent hit delta. The printed market requests=8 per phase counts HTTP requests to local Hub, not vendor requests.

| Series | Cold ms | Warm ms |
|---|---:|---:|
| SOXL 1m all | 428.567 | 2.674 |
| SOXL 1m intraday | 90.417 | 3.010 |
| SOXL 5m all | 332.173 | 5.555 |
| SOXL 5m intraday | 105.719 | 3.664 |
| SOXS 1m all | 318.785 | 3.469 |
| SOXS 1m intraday | 98.700 | 5.080 |
| SOXS 5m all | 320.523 | 5.255 |
| SOXS 5m intraday | 102.765 | 5.381 |

Mean cold 224.706125ms, mean warm 4.261ms, ratio 52.7355x. Warm max 5.555ms; eight samples are not a statistically robust P95 gate. Cold vendor history calls 8; warm vendor history calls 0, inferred from the probe PASS criteria. This closes the operator-reported real fixed-history restart-reuse subgate for these eight queries. Original JSON evidence and database remain with operator; not independently inspected here. Namespace cardinality and row count after v2 not re-measured. No raw quotes, credentials, or account identifiers committed.

Keep candidate behavior frozen for this subgate. This does not establish arbitrary cursor/gap-fill coverage, real latest-tail reuse across closures, real WS repair/reconnect, crash recovery on native OS, Windows native runtime, licensing, or OpenBar integration. Native SOXS 5m opening-price inconsistency remains open independently. No default enablement, main merge, production replacement, or release.
