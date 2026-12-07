#!/usr/bin/env bash
# T1 probe: does the vendor's trading-session API publish the US 23/5 overnight
# segment yet? The exchange cutover is 2026-12-26; before that the answer is
# expected to be "absent" (see US235Cutover in hub/candlestick_agg.go).
#
# Exit codes: 0 = overnight segment present, 2 = still absent, 1 = probe failed.
# Appends one row to docs/remediation/docs/us-235-probe-log.md so runs accumulate.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

env_file="${LB_HUB_ENV_FILE:-$HOME/.config/longbridge-hub/hub.local.env}"
log_file="docs/remediation/docs/us-235-probe-log.md"

if [[ ! -f "$env_file" ]]; then
  echo "env file not found: $env_file" >&2
  exit 1
fi

token="$(grep '^LB_HUB_API_TOKEN=' "$env_file" | head -1 | cut -d= -f2-)"
port="$(grep '^LB_HUB_PORT=' "$env_file" | head -1 | cut -d= -f2-)"
host="$(grep '^LB_HUB_HOSTS=' "$env_file" | head -1 | cut -d= -f2-)"
port="${port:-44130}"
host="${host:-127.0.0.1}"

if [[ -z "$token" ]]; then
  echo "LB_HUB_API_TOKEN missing in $env_file" >&2
  exit 1
fi

body_file="$(mktemp)"
trap 'rm -f "$body_file"' EXIT

code="$(curl -sS -o "$body_file" -w '%{http_code}' -H "Authorization: Bearer $token" \
  "http://${host}:${port}/v1/trading-session")"
if [[ "$code" != "200" ]]; then
  echo "trading-session returned HTTP $code" >&2
  head -c 300 "$body_file" >&2
  exit 1
fi

verdict="$(python3 - "$body_file" <<'PY'
import json, sys
data = json.load(open(sys.argv[1]))
us = None
for market in data.get("sessions", []):
    if str(market.get("market", "")).upper() == "US":
        us = market
        break
if us is None:
    print("ERROR|no US market in response")
    raise SystemExit(0)
segments = us.get("sessions") or []
labels = []
overnight = False
for seg in segments:
    begin = str(seg.get("beginTime") or seg.get("begin_time") or "")
    end = str(seg.get("endTime") or seg.get("end_time") or "")
    session = str(seg.get("tradeSession") or seg.get("trade_session") or "")
    labels.append(f"{begin}-{end} {session}".strip())
    if session.lower().startswith("overnight") or begin.startswith("21:00"):
        overnight = True
print(("PRESENT" if overnight else "ABSENT") + "|" + "; ".join(labels))
PY
)"

status="${verdict%%|*}"
detail="${verdict#*|}"
now_utc="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
now_local="$(date +%Y-%m-%dT%H:%M:%S%z)"

if [[ "$status" == "ERROR" ]]; then
  echo "probe failed: $detail" >&2
  exit 1
fi

if [[ ! -f "$log_file" ]]; then
  cat > "$log_file" <<'HEAD'
# 23/5 会话接口复测记录（T1）

由 `scripts/probe-23-5-session.sh` 追加。判据：US 是否出现 `21:00` 起或 `Overnight` 的时段。

| 本地时间 (UTC 偏移) | UTC | 结论 | US 时段 |
|---|---|---|---|
HEAD
fi

printf '| %s | %s | %s | %s |\n' "$now_local" "$now_utc" "$status" "${detail:-—}" >> "$log_file"

echo "verdict: $status"
echo "US segments: ${detail:-—}"
echo "logged to $log_file"

# Warn when run before the change is in effect, so an ABSENT result is not a surprise.
effective_epoch="$(python3 - <<'PY'
import datetime
from zoneinfo import ZoneInfo
# 2026-12-06 21:00 America/New_York (change takes effect)
print(int(datetime.datetime(2026, 12, 26, 21, 0, tzinfo=ZoneInfo("America/New_York")).timestamp()))
PY
)"
if [[ "$status" == "ABSENT" && "$(date +%s)" -lt "$effective_epoch" ]]; then
  echo "note: before the 2026-12-26 exchange cutover, ABSENT is the expected baseline."
fi

[[ "$status" == "PRESENT" ]] && exit 0 || exit 2
