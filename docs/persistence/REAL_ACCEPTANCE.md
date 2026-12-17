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


## M4d remaining independent probes (no production behavior changes)

Keep 2a65b92 and its passing DB/report frozen. Use a separate dedicated empty database named market-advanced-test.db on the same loopback test port 44131. The advanced script imports persistent-cache-probe.py in its own directory. It reuses the validated 200-row cold-history-v2.json baseline (not the older failed run). No raw quote evidence, token or account identifier is written. No automatic process killing, restart, credential changes or production use.

### Internal gap: 4 native 1m series
For each SOXL/SOXS and all/intraday, seed indices 0..94 and 100..199 of the known dense 200-row RTH window (5 missing rows), then request all 200, then repeat. PASS requires one history token per seed, one gap-fill/hit and one history token on merge, exact seed overlaps and exact full cold-baseline digest, then zero history tokens and one hit on replay. Four series: 16 local requests, 12 history tokens. Existing planner computes a 7-row subrequest (5 missing + 2 overlaps); this row count is inferred from source/CI regression, not independently measured by live wire telemetry. No claim of arbitrary gaps or other periods.
```sh
python3 persistent-cache-advanced-probe.py --confirm-dedicated --mode gap --baseline cold-history-v2.json --output gap-v2.json
```

### Active latest tail: separate optional step
Prefer SOXL 1m all, after at least 60 contiguous minutes of the same active trading session, away from transitions. 60-row normal seed, different 40-row normal request bypasses the identical L1 key, then 40-row fresh comparison. PASS requires one actual latest wire token and one persistent tail merge/hit on normal, one actual wire token and fresh/upstream on fresh, at least 38 shared closed rows, zero mismatches. Expected vendor tail size 20 inferred from source, not an independently measured wire count. Incompatible/sparse/stale seed or absent merge is INCONCLUSIVE; bad freshness or mismatched closed rows FAIL. No waiting loop or retries. Do not run against production.
```sh
python3 persistent-cache-advanced-probe.py --confirm-dedicated --mode latest --output latest-tail-v2.json
```

### Abnormal process exit: only after gap PASS, only on disposable test instance
Optional separate step: operator identifies and kills **only** the isolated test Hub process without graceful shutdown (not production, not a name-based kill); then restarts the same binary/config/DB. Do not kill during writes intentionally for this gate. Before any market requests after restart, require read-only DB counts: active run marker, at least 800 retained rows, zero page and dense proofs. Revalidate four baseline series with one history token each, then identical zero-wire replay. The kill itself is operator-confirmed, not independently executed or verified by script. Check same DB/path, no other clients. No power-loss or disk-full claim.
```sh
python3 persistent-cache-advanced-probe.py --confirm-dedicated --confirm-test-process-killed --mode crash-check --db market-advanced-test.db --baseline cold-history-v2.json --gap-evidence gap-v2.json --output crash-v2.json
```
Keep all reports separate. Only 16/3/8 maximum local market requests respectively; health checks excluded. Real WS/reconnect, authorized data retention, native-data defect and OpenBar integration remain separate gates.


## 2026-12-17 advanced real acceptance and renewed scope incident
Reviewed all three uploaded JSON reports; both gap and crash reports reference the same cold-baseline digest. Four real dense 1m gaps passed; 12 history tokens across 16 local requests, gapFills=4, hits=8, errors=0. Replay 1.471–2.344ms. Latest SOXL 1m all Overnight passed: 60-row seed, 40-row merged request, tailMerges=1, one latest wire token, 39 closed rows equal to fresh and zero mismatch. Normal 300.082ms, fresh 346.374ms; forming-bar difference excluded. Exact 7/20 wire row counts are still inferred from source, not captured live. Crash safety passed: operator-confirmed abnormal exit, 859 rows retained, zero proofs/pages before requests, four baseline-identical revalidations with one history token each followed by four identical zero-wire hits. However series_state=4 -> 8 and candle_bars=859 -> 1659 on revalidation despite identical query identities; renewed namespace drift is strongly indicated, not a successful same-scope storage recovery. Do NOT close stable-scope gate. The v2 fix removed presentation metadata from identity, so actual member, region, quote level, package keys or a binary/config discrepancy must be investigated. No old-scope aliasing, no authorization weakening and no deletion. Original report remains PASS for its narrowly defined crash safety checks; qualification recorded here. Independent power-loss, real WS recovery, license, and native malformed-bar gates remain open.

### Read-only entitlement diagnosis
Use the existing advanced test DB and same verified binary, no candle requests. New script persistent-scope-probe.py imports persistent-cache-probe.py; obtains current authenticated /v1/meta and health, computes exact v2 namespace candidates for all supported configured region values, compares them locally against DB rows (only counts exported). It also compares keyed local fingerprints of memberId, quoteLevel, packageKeys and authMode across restart. May make a profile request, never a history or latest candle request. Region is not exposed by /v1/meta: report candidate match counts, not a claim of actual config. A matching candidate establishes the hash calculation, not entitlement validity beyond the Hub check. The historical profile before the already completed crash is unavailable, so this is a new observation, not reconstruction of the lost profile. Start with a graceful restart of the isolated test instance; if no drift, do not infer the earlier crash root cause is fixed. Keep the private .scope-local.json on the test machine; do not upload it. Only share the terminal report. No Go/SQLite production changes.
```sh
python3 persistent-scope-probe.py --confirm-dedicated --phase before
# Gracefully stop and restart only the dedicated Hub with identical binary/config/db.
python3 persistent-scope-probe.py --confirm-dedicated --phase after
```

## Confirmed QuoteLevel order drift and v3 retest
Operator reported two real connection profiles, each containing the same 27 unique full semicolon-separated OpenAPI records; exact sorted records identical, no additions/removals, 26 positions changed. Account, package keyset and auth mode fingerprints unchanged. No account identifier or actual permission profile is committed. This establishes order-only QuoteLevel drift in the observed reconnects, not a blanket guarantee for every prior run. Namespace v3 sorts only the observed code:OpenAPI|code|Global-or-Mainland|LVdigits/NBBO/Delay grammar with unique four-character ASCII uppercase/digit codes; complete records retained, unknown/duplicate/conflicting syntax kept opaque exactly. Member, region, package keys, package validity, feed semantics and full level content remain identity. No v1/v2 migration or aliasing. Regression covers 27-entry permutations, real level change isolation, clean restart and simulated unclean marker with same-scope revalidation, plus v2 isolation. Python scope diagnostic now reports raw and canonical QuoteLevel changes independently (new private schema/state). Advanced crash gate additionally requires unchanged series_state and candle_bars after revalidating identical stored windows. The earlier 4->8 and 859->1659 incident now fails the gate. For new test use new directory and empty DB named market-advanced-test.db; copy existing passing baseline JSON, do not overwrite old reports/database. Gap then optional scope before/after and crash-check. Fixed-history v3 cold/warm can be verified separately. Old v2 data ages out under existing retention. No OpenBar or realtime path changes. Native runtime and real authorization/licensing gates still separate.


## 2026-12-17 v3 same-scope crash recovery — real acceptance
Reviewed operator-supplied gap-v3.json (03:48 UTC) and crash-v3.json (03:49 UTC) against the strengthened cardinality gate for candidate bd3f76a (CI 49970037642). Reports share identical baseline digest, all four ordered native US 1m series passed, and per-series merged, replay, revalidated and post-crash replay digests agree exactly. Gap: 16 local market requests, 12 history tokens, 4 gap fills, 8 hits; replay mean 3.172ms (2.436–4.296ms). Crash: operator-confirmed abnormal exit, active marker, 12 series states and 2459 candle rows retained, zero coverage/pages before revalidation. After four history revalidations and four zero-wire hits, series_state remains 12, candle_bars remains 2459, coverage 4, pages 0. Replay mean 2.324ms (1.986–2.567ms). Errors and dirtyOverflow zero in both reports. The 2459 rows are consistent with reuse of the previous 1659-row test DB plus 800 new v3 rows, rather than the prescribed empty DB; this is an inference from counts, not direct namespace inspection. No claim that the entire database contains only one namespace per logical series. The two reports demonstrate same-cardinality recovery without the prior extra 800 rows/4 states, not an independent check of the v3 permission diagnostic fingerprints or binary identity (operator workflow supplies version). Close observed four-series gap and abnormal-restart duplicate-storage subgates; retain v3 clean-restart 1m/5m page replay and canonical-profile before/after verification as separate uncompleted evidence. Prior v2 real overnight tail merge evidence remains valid for that version; no change to tail logic in v3. Preserve old databases/reports; no migration or deletion. No raw quotes, account identifiers or private profile fingerprints committed. Real WS audit/reconnect, malformed native SOXS 5m, licensing, Windows native runtime, and OpenBar integration remain independent blockers. No production replacement or release.


## Real streaming / audit observation (separate from history gates)
The new standalone cmd/persistent-ws-probe uses the already pinned Gorilla WebSocket dependency. No Hub production logic changes. Acceptance packages contain longbridge-hub-ws-probe (Windows .exe) and its checksum. Use only the dedicated instance on 127.0.0.1:44131, existing verified v3 DB/config, LB_HUB_UNIFIED_US_SESSIONS=true and persistence enabled; no other streaming clients. Prefer active liquid US trading with at least 60 minutes in the current session. Set LB_HUB_API_TOKEN privately in the probe terminal if required (never in URL or command-line flags). The tool does not manipulate network connections, restart Hub, request history/latest HTTP candles, or execute trades. It opens SOXL 1m reliable-v1 all and intraday sockets (two independent scopes, shared backing) and observes for 135 seconds by default, range 30..180. Local health before/after and redacted counts only, no prices/identities/raw frames in evidence. Never infer RTH push coverage from an Overnight test.

```sh
./longbridge-hub-ws-probe --confirm-dedicated --seconds 135 --output ws-v3.json
```

Stream PASS requires both snapshots, valid reliable envelope/contiguous sequences/watermarks/finality, all-session live push, no frame validation failure and matching connection epochs/build commits; intraday rows/preview must never contain overnight or extended sessions. It does not require RTH pushes during Overnight. Audit persistence PASS separately requires increased attempts, auditWrites and auditRows in the same upstream epoch without persistence errors/overflow. Actual repair counts and pending notices are reported; absence of a real mismatch/repaired row is not proof of the repair branch. Ordinary gap counts/dirty series remain visible; a PASS is a protocol/persistence observation, not proof of complete tape or clean analytical inputs. Natural upstream epoch change may yield ordered notice -> epoch gap -> close 1011 on both sockets; bounded new handshake checks a new stream epoch and fresh snapshot. Without an observed epoch change, recovery remains INCONCLUSIVE, not failed or passed. No forced outage on a production/shared network. A post-epoch snapshot is not proof of historical gap recovery or OpenBar integration. Native SOXS 5m defect, actual entitlement/licensing and other remaining release gates unchanged. Exit 0 only stream and audit persistence PASS, 1 failure, 2 inconclusive. Inspect all independent statuses.


## First real WS probe rejected frames — 2026-12-17
Operator ws-v3.json against bd3f76a: all client accepted a 1000-row snapshot, one push and one reconciliation notice (pending=1, no repair), then rejected a preview at frame 6; intraday client rejected snapshot validation at frame 3; zero audit attempts, no epoch event. Preserve FAIL report. Source review of hub/candle_price_preview.go shows the preview payload is nested under preview, not flat. hub/subscription_hub.go publishes cached backing session in snapshot header; requestedSession and effectiveSession differ for unified RTH (intraday vs all), with row-level filter. The original probe misunderstood both contracts. No raw rejected frames retained, so exact RTH rejection field cannot be independently confirmed from the report alone. Fix only probe decoding and validation: require ack effectiveSession=all, snapshot session matches backing, exact watermark, row-level requested-session filter; decode nested preview and require matching symbol/period, valid minute times, known session, positive finite price and hasTradeActivity presence. No production Hub changes. Literal wire JSON positive and negative tests ensure the intended contract is accepted and actual RTH leak/wrong watermark/wrong backing/flat preview/identity mismatches still rejected. Rerun with new evidence name ws-v3-retest.json; reuse existing bd3f76a test Hub and DB. Actual audit/repair/reconnect remains unverified; first probe defect must not be counted as successful real test.


## Real WS acceptance and initial audit epoch mismatch — 2026-12-17
Operator report ws-v3-retest-20261217-124521.json against bd3f76a, UTC 04:45:21, 135 seconds: stream PASS, ETH 280 frames, snapshot 998 rows, 194 candle pushes, 77 previews, 6 reconcile notices, 4 repaired row entries, 7 cumulative pending entries, no gap/overflow/protocol error. RTH 3 frames, 390-row snapshot, no live pushes during Overnight, no session leaks. Audit attempts 3, failures 0, mismatches 3, dirty series 1, persisted rows/writes 0, epoch event absent. Close observed Overnight reliable protocol and repair-notice subgates, not complete tape or verified repaired-row accuracy. RTH live pushes, actual durable audit and reconnect remain open. Source defect: native notifyEpochChange skips epoch <=1, SubscriptionHub epoch defaults to 0, Meta reports actual epoch 1; beginPersistentAudit rejected it. Fix only initial 0->1 mapping when a native epoch accessor independently reports 1 before fetch; all later mismatches rejected, actual epoch recorded in observation and rechecked with existing scope/dirty fences. No change to subscription epoch or wire protocol, dense page proof, history/namespace, SQLite schema, OpenBar. Add health counters for audit skips (epoch, scope, page, cut, commit) and corresponding probe report deltas (null on old Hub). Mock tests model native initial generation, actual later mismatch, in-flight generation change, and sparse page rejection. The source defect explains zero admission at initial epoch but report lacks direct reason counters; live fix and page eligibility must still be retested. Do not claim all dirty rows repaired or that audit page is dense. Retest with new Hub binary and new probe, existing v3 DB, unified US sessions, unique report filename. Preserve all prior reports.


## Real initial-epoch audit persistence retest — PASS, 2026-12-17
Operator report ws-audit-fix-20261217-125708.json, UTC 04:57:08, 135 seconds, both reliable capability frames identify 38440ff (CI 49978952877). ETH: 450 frames, 1000 snapshot rows, 327 candle pushes, 115 previews, 5 reconcile notices, 2 repaired row entries, 5 cumulative pending entries, no gap, overflow or protocol error. RTH: 3 frames, 390 filtered snapshot rows, no live push or preview during Overnight, no error. Stream PASS. Audit attempts 3, failures 0, mismatches 2, writes 3, cumulative committed rows 56 (not necessarily distinct identities). All five audit skip counters epoch/scope/page/cut/commit zero. Audit persistence PASS. Compared with bd3f76a's 3 attempts and zero writes, this verifies the observed initial-generation write path after the targeted fix; not a throughput benchmark or independent SQLite readback proof. Close real initial-epoch audit persistence subgate. AuditDirtySeries remains 1, and no live confirmed frame was observed; repaired entries and pending counts are cumulative, not a complete final set. Do not equate durable vendor-page proof with full live-series integrity or authorization to replay historical alerts. No natural epoch event, so reconnect stays INCONCLUSIVE. RTH live push, post-reconnect revalidation, cross-view revision invalidation, stale fresh-response proof handling, clean v3 multi-period restart, native malformed SOXS 5m handling, licensing and native Windows acceptance remain independent. Preserve report and previous evidence. No production change or release.
