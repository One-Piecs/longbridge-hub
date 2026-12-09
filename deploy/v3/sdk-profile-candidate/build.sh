#!/usr/bin/env bash
# Compatibility alias: the profile patch is now the normal deployment build.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
exec bash "$here/../build-candidates.sh" "$@"
