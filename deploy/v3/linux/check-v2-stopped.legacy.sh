#!/usr/bin/env bash
# Local default user-unit check only; cannot detect remote/manual owners.
set -euo pipefail
state=$(systemctl --user show longbridge-hub.service --property=ActiveState --value)
case "$state" in
  inactive|failed) ;;
  *) printf 'Refusing V3 start: V2 unit state is %s\n' "$state" >&2; exit 1 ;;
esac
