#!/usr/bin/env bash
# Post-open check for the 23/5 cutover: run T1 (does the vendor publish the
# overnight session yet?) and confirm candles still synthesize after the US open.
#
# Usage: post-open-check.sh [--force]
#   without --force it refuses to spend vendor calls before the US open
# Exit codes: 0 all checks passed, 2 T1 still absent, 3 synthesis looks broken,
#             4 run too early (no vendor calls made), 1 probe/HTTP failure.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

env_file="${LB_HUB_ENV_FILE:-$HOME/.config/longbridge-hub/hub.local.env}"
log_file="docs/remediation/docs/post-open-log.md"
force=false
[[ "${1:-}" == "--force" ]] && force=true

if [[ ! -f "$env_file" ]]; then
  echo "env file not found: $env_file" >&2
  exit 1
fi
token="$(grep '^LB_HUB_API_TOKEN=' "$env_file" | head -1 | cut -d= -f2-)"
port="$(grep '^LB_HUB_PORT=' "$env_file" | head -1 | cut -d= -f2-)"
host="$(grep '^LB_HUB_HOSTS=' "$env_file" | head -1 | cut -d= -f2-)"
port="${port:-44130}"
host="${host:-127.0.0.1}"
base="http://${host}:${port}"

if [[ -z "$token" ]]; then
  echo "LB_HUB_API_TOKEN missing in $env_file" >&2
  exit 1
fi

# 23/5 trading means the US market is live almost around the clock, so the gate is
# "is any US session open right now", not "has the regular session opened today".
# 20:00-21:00 ET is the only pause in the new schedule.
session_state="$(python3 -c '
import datetime
from zoneinfo import ZoneInfo
now = datetime.datetime.now(ZoneInfo("America/New_York"))
h = now.hour
if now.weekday() >= 5 and h < 20:
    state = "closed (weekend %s ET)" % now.strftime("%a %H:%M")
elif h == 20:
    state = "closed (maintenance %s ET)" % now.strftime("%H:%M")
elif 21 <= h or h < 4:
    state = "global"
elif h < 9 or (h == 9 and now.minute < 30):
    state = "pre"
elif h < 16:
    state = "regular"
else:
    state = "post"
print(state)
')"
if [[ "$force" != true && "$session_state" == closed* ]]; then
  echo "US market not trading: $session_state; not spending vendor calls. Use --force to override."
  exit 4
fi
echo "US session: $session_state"

[[ -f "$log_file" ]] || cat > "$log_file" <<'HEAD'
# 23/5 开盘后检查记录

由 `scripts/post-open-check.sh` 追加：T1 会话接口判定 + 上游/合成健康快照。

| 本地时间 | T1 | dirty 序列 | overnight 跳过 | epoch | 最近 1m K 线 | 今日 intraday 行数 |
|---|---|---|---|---|---|---|
HEAD

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT

# 1) T1: vendor trading-session - does US have an overnight segment now?
t1_status="ABSENT"
t1_out="$(bash scripts/probe-23-5-session.sh 2>&1 || true)"
grep -q '^verdict: PRESENT' <<<"$t1_out" && t1_status="PRESENT"

# 2) Health snapshot (no vendor quota).
code="$(curl -sS -o "$tmp" -w '%{http_code}' -H "Authorization: Bearer $token" "$base/health")"
if [[ "$code" != "200" ]]; then
  echo "health returned HTTP $code" >&2
  exit 1
fi
health="$(python3 - "$tmp" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
up = d.get("upstream") or {}
skip = d.get("calendarSkipBreakdown") or {}
print("\t".join([
    str(d.get("status")),
    str(up.get("status")),
    str(up.get("epoch")),
    str(d.get("dirtyCandleSeriesCount") or 0),
    str(skip.get("overnight") or 0),
]))
PY
)"
IFS=$'\t' read -r h_status u_status epoch dirty overnight <<<"$health"

# 3) Recent 1m candles for a subscribed symbol (one vendor call on cache miss).
today="$(TZ=America/New_York date +%Y-%m-%d)"
recent_code="$(curl -sS -o "$tmp" -w '%{http_code}' -H "Authorization: Bearer $token" \
  "$base/v1/kline?symbol=SOXL.US&period=1m&count=5&adjust=none&session=all")"
recent="$(python3 - "$tmp" "$recent_code" <<'PY'
import json, sys, time
raw = open(sys.argv[1]).read()
try:
    d = json.loads(raw)
except Exception:
    print("bad-json"); raise SystemExit(0)
rows = d.get("candles") or []
if not rows:
    print("empty"); raise SystemExit(0)
last = rows[-1]
stamp = last.get("timestamp", "")
# /v1/kline?session=all returns vendor bars, which during the global session are
# overnight rows: the hub does not synthesize those, it serves what upstream has.
age = ""
try:
    import datetime
    t = datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    age = f"{int(time.time() - t.timestamp())}s"
except Exception:
    pass
print(f"{len(rows)}:{stamp}:{last.get('session','')}:age={age}")
PY
)"

# 4) Today's intraday history row count (one vendor call).
hist_code="$(curl -sS -o "$tmp" -w '%{http_code}' -H "Authorization: Bearer $token" \
  "$base/v1/kline/history?symbol=SOXL.US&period=1m&adjust=none&session=intraday&mode=date&start=${today}&end=${today}&count=1000")"
rows_today="$(python3 - "$tmp" "$hist_code" <<'PY'
import json, sys
raw = open(sys.argv[1]).read()
try:
    d = json.loads(raw)
except Exception:
    print("bad-json"); raise SystemExit(0)
rows = d.get("candles") or []
print(len(rows) if rows else 0)
PY
)"

now_local="$(date '+%Y-%m-%dT%H:%M:%S%z')"
printf '| %s | %s | %s | %s | %s | %s | %s |\n' \
  "$now_local" "$t1_status" "$dirty" "$overnight" "$epoch" "$recent" "$rows_today" >> "$log_file"

echo "POST-OPEN h_status=${h_status} upstream=${u_status} epoch=${epoch} dirty=${dirty} overnight_skipped=${overnight} t1=${t1_status} recent_1m=${recent} intraday_rows_today=${rows_today}"
echo "logged to $log_file"

# Verdict: a healthy open has candles and no poisoned series.
if [[ "$h_status" != "ok" || "$u_status" != "connected" ]]; then
  echo "upstream unhealthy" >&2
  exit 3
fi
if [[ "$dirty" != "0" ]]; then
  echo "dirty candle series present" >&2
  exit 3
fi
if [[ "$recent" == "empty" || "$recent" == "bad-json" ]]; then
  echo "no recent candle returned; synthesis may be broken" >&2
  exit 3
fi
[[ "$t1_status" == "PRESENT" ]] && exit 0 || exit 2
