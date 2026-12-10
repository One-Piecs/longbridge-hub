# Paired live candidate
This branch combines the diagnostic recorder from a47fe9a with the reviewed
display-only same-second quote fix from 13afbf9. The production branch
remains separate; no release. Unified sessions remain opt-in.

Use the same external Hub config and existing auth, not a second instance.
For the comparison explicitly enable unified sessions:

```sh
LB_HUB_UNIFIED_US_SESSIONS=true \
LB_HUB_TRACE_FILE="$HOME/Desktop/hub-soxl-$(date +%Y%m%d-%H%M%S).jsonl" \
LB_HUB_TRACE_SYMBOL=SOXL.US LB_HUB_TRACE_PERIOD=1m \
./longbridge-hub-darwin-arm64 serve --env-file /actual/path/hub.env
```

Use OpenBar candidate 847253bc or newer matching build. Its embedded Hub
dependency is deliberately unchanged: the paired test must use this external
Hub. Capture SOXL 1m ETH for 3–5 minutes. Compare generation, routing, actual
writes, client sequence matching and displayed vs quote price; check no
canonical OHLCV regression and confirm end.Dropped==0. Do not infer the
trade order within a second from the local capture order. See the baseline
trace documentation for field units, privacy and limits.
