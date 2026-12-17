# Original OpenBar demand acceptance (T7)
 
Core candidate 5317810fcf475f2a872049ea393c821d4f21c97c, CI 50017784960 SUCCESS (all 8 jobs). Freeze runtime Go code for this batch. No OpenBar patch, production release or new endpoint. This collector uses existing /health only; it does not make candle HTTP or WS subscriptions. /health calls upstream.Meta and can refresh metadata, so aggregate wire deltas are not pure candle counts. No token, raw health JSON, account ID, symbol, price, query or raw frame is saved.

## Isolation and launch
Use the authorized dedicated test instance on loopback port 44131, never 44130. Stop other OpenBar instances and other test probes. Do not run two simultaneous upstream Hub instances on the same credentials unless the operator has independently verified the account/session permits it. If production must remain active, use separate authorized test credentials or defer this test. Do not modify the production env file/database. The CLI env file does not override preexisting environment variables.

Use the same candidate Hub binary for cache-off and cache-on. On macOS:
 
    LB_HUB_PORT=44131 LB_HUB_PERSISTENCE_ENABLED=false ./longbridge-hub-cache serve --env-file "$HOME/.config/longbridge-hub/hub.local.env"

For cache-on, use a new dedicated path (never delete existing evidence):

    LB_HUB_PORT=44131 LB_HUB_PERSISTENCE_ENABLED=true LB_HUB_PERSISTENCE_PATH="$HOME/.config/longbridge-hub/data/openbar-demand-20261217.db" ./longbridge-hub-cache serve --env-file "$HOME/.config/longbridge-hub/hub.local.env"

If the binary name differs, use the actual package file. Fully quit the original OpenBar before launching its executable directly with OPENBAR_LONGBRIDGE_HUB_URL=http://127.0.0.1:44131. Its source at adf1fdb reads the local tier env override before manual tier. Set OPENBAR_LONGBRIDGE_HUB_TOKEN in the launch environment only if needed; use the same authorized dedicated token (do not paste into chat, command history, or output). Existing local env token fallback can be used when it matches the dedicated instance. Verify source is Longbridge local at 44131; stop if fallback/embedded/manual is selected. Do not edit saved settings; remove the launch override by quitting that process and launching normally after test. Disable trading/alerts that could cause live orders; use a view-only chart layout and no replay. Keep identical chart configuration and symbol/session/period order in both runs.

## Two captures, not repeated historical probes
Start the collector in another terminal before opening OpenBar. Run cache-off baseline first; then stop both processes, start cache-on dedicated Hub, repeat identical action sequence. Prefer identical market-session regime. A 90-second mixed run is sufficient for the first comparison:

    python3 openbar-demand-probe.py --confirm-dedicated --cache off --stage mixed --seconds 90 --output openbar-off.json

    python3 openbar-demand-probe.py --confirm-dedicated --cache on --stage mixed --seconds 90 --output openbar-on.json

After START, launch original OpenBar; use a single chart SOXL 1m ETH; switch SOXS; switch 5m then back 1m; scroll left once; repeat original symbol; leave chart idle until sample ends. Avoid other operations and other clients. Allow pending requests to finish near the end. Record which steps actually completed, any source switch, chart/price desynchronization, unexpected gaps, CHAN/WAVE/Pine problems, or UI delay. If no completed candle HTTP requests, busy boundary, active quota/backoff, multiple observed clients, process/epoch change or pending persistence, interpret as inconclusive. Do not infer RTH live behavior outside RTH. Optional later per-stage captures only if mixed run leaves ambiguity.

## Interpretation
OBSERVED is an observational status, not correctness or release PASS. Compare request class/size deltas, Fresh 1000 count, legacy count, gateway mean duration, fresh accumulation, window merges/reused rows and fallback. Wire token totals include background activity, subscriptions and metadata. No attribution by symbol or individual request; no UI paint timing, no actual provider OHLCV parity, no independent process identity, no guarantee a transient client was not present between samples. No OHLCV, websocket, confirmed push, real reconnect or native Windows gate is waived. No need to repeat already established strict history restart tests merely for this demand capture. Do not change Fresh or legacy semantics to improve numbers. If Fresh-first dominates, report limited client benefit and obtain explicit direction before changing that contract.

## Diagnostic candidate (v2)
Use matching v2 binary and collector from the same package. If only one OpenBar process is running (and no other app/probe uses the test Hub), include --confirm-single-app in both capture commands. Multiple WS connections are then permitted; the operator declaration is not process identity verification. Native metrics separate seed pull demand, token admission and SDK execution (includes decoding; not pure network RTT). In-flight boundaries remain inconclusive; use final idle period, but background streaming may make strict quiescence unavailable. No need to repeat older strict-history probes. Compare diagnostic populations separately; native seed pulls are a subset of latest commands. 
