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
