#!/usr/bin/env bash
# The normal V3 artifact is profile-enabled. No publication or installation.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
exec python3 "$here/build-live.py" candidates "$@"
