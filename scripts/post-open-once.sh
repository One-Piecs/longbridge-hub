#!/usr/bin/env bash
# One-shot wrapper for the 23/5 post-open check: run the check, keep its output,
# then remove the calendar job so it fires exactly once.
set -uo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

log_dir="${HOME}/Library/Logs/longbridge-hub"
mkdir -p "$log_dir"
plist="${HOME}/Library/LaunchAgents/com.longbridge-hub.postopen.plist"

{
  echo "=== $(date '+%Y-%m-%dT%H:%M:%S%z') post-open check"
  bash scripts/post-open-check.sh
  echo "=== exit=$?"
} >> "${log_dir}/postopen.log" 2>&1

rm -f "$plist"
launchctl bootout "gui/$(id -u)/com.longbridge-hub.postopen" 2>/dev/null || true
