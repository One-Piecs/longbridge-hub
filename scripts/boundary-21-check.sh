#!/usr/bin/env bash
# One-shot check of the 23/5 boundary: watch the hub synthesize overnight bars across
# 21:00 ET (the end of the exchange's maintenance pause) and record the verdict.
#
# Expects to be started a few minutes before 21:00 ET. It appends to a repo log, then
# removes its own launchd job so it fires exactly once.
set -uo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

env_file="${LB_HUB_ENV_FILE:-$HOME/.config/longbridge-hub/hub.local.env}"
log_dir="${HOME}/Library/Logs/longbridge-hub"
mkdir -p "$log_dir"
log="${log_dir}/boundary21.log"
verdict_log="${root}/docs/remediation/docs/boundary-21-log.md"
plist="${HOME}/Library/LaunchAgents/com.longbridge-hub.boundary21.plist"

if [[ ! -f "$env_file" ]]; then
  echo "env file not found: $env_file" >>"$log"
  exit 1
fi
token="$(grep '^LB_HUB_API_TOKEN=' "$env_file" | head -1 | cut -d= -f2-)"
port="$(grep '^LB_HUB_PORT=' "$env_file" | head -1 | cut -d= -f2-)"
port="${port:-44130}"

if [[ ! -f "$verdict_log" ]]; then
  cat > "$verdict_log" <<'HEAD'
# 21:00 边界合成验证记录

由 `scripts/boundary-21-check.sh` 自动追加：订阅 `session=all`，看 hub 是否在
20:55–20:59（维护暂停内）**不**出 bar、并在 21:00 之后立即出第一根夜盘 bar。

| 时间 | 结论 |
|---|---|
HEAD
  printf '| %s | %s |\n' "$(date '+%Y-%m-%dT%H:%M:%S%z')" "初始化" >> "$verdict_log"
fi

{
  echo "=== $(date '+%Y-%m-%dT%H:%M:%S%z') boundary 21:00 check"
  LB_PROBE_WS_URL="ws://127.0.0.1:${port}/v1/stream" \
  LB_PROBE_WS_TOKEN="$token" \
  LB_PROBE_SYMBOL="${LB_PROBE_SYMBOL:-SOXL.US}" \
  LB_PROBE_SECONDS="${LB_PROBE_SECONDS:-780}" \
  LB_PROBE_LOG="$verdict_log" \
  GOPROXY=off GOCACHE="${GOCACHE:-/tmp/longbridge-hub-go-cache}" \
  go test ./hub -run TestProbeOvernightBoundary21 -count=1 -v -timeout 20m
  echo "=== exit=$?"
} >>"$log" 2>&1

# A probe that could not reach the hub proves nothing about the boundary: keep the job
# armed so the next boundary is checked instead of silently losing the window.
if grep -q 'connection refused' "$log" 2>/dev/null; then
  echo "hub unreachable during the window; job kept armed for the next boundary"
else
  rm -f "$plist"
  launchctl bootout "gui/$(id -u)/com.longbridge-hub.boundary21" 2>/dev/null || true
fi
