# v2.3.6 release preparation (not published)

Production source: 13afbf9742d290a00b5d29eb698d2d5bc439705e
Live diagnostic source: cc17cb804ab267cf01a5832a19f397659f1d744e
Previous release source: 8a4159e3b3bf7ea896a23e3ef76b153d77a4f9b6

## Scope
- Keep distinct same-second US quote price previews with an independent display watermark; reject older observations and unchanged repeats.
- Keep canonical candle aggregation, official OHLCV, SDK version, history query policy and wire protocol unchanged.
- The diagnostic version includes additional opt-in trace instrumentation; the release source excludes it. The preview predicate is the same; the release binary still needs its own integration verification.

## Publication gate
The preparation workflow has read-only permissions and builds five platform artifacts; it cannot create a release or move tags.
Before publishing, record actual acceptance of OpenBar e81475c with the external Hub, including background/resume, reconnect and closed OHLCV. Do not claim these are complete from CI or a trace alone.
After acceptance, build the final version (VERSION=v2.3.6) from exactly the pinned source, verify SHA256SUMS and rerun the tests. Ensure the tag does not exist, create a new immutable tag at the source commit (not this workflow commit), upload all artifacts to a draft, then publish Latest only after checks. Never overwrite v2.3.5.
OpenBar should then resolve github.com/One-Piecs/longbridge-hub/v2@v2.3.6, regenerate go.sum and license inventory, and rerun its complete CI including embedded Hub before publishing. Do not substitute an unverified checksum.
