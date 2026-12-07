#!/usr/bin/env bash
# Create a fresh local checkout. Never pushes or changes an existing clone.
set -euo pipefail
BASE=7b47453965067295586955a18c0b030d4fa12be1
REMOTE=https://github.com/One-Piecs/longbridge-hub.git
PACKAGE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
DEST=${1:-}
if [[ -z "$DEST" || -e "$DEST" ]]; then echo 'Usage: bash scripts/prepare-v3.sh /new/nonexistent/checkout' >&2; exit 1; fi
# Remote branch must not exist; any connection failure is also fatal.
set +e
git ls-remote --exit-code --heads "$REMOTE" refs/heads/v3 >/dev/null
rc=$?
set -e
case $rc in 2) ;; 0) echo 'Remote v3 exists; inspect it manually, no overwrite.' >&2; exit 1;; *) echo 'Remote check failed.' >&2; exit "$rc";; esac
git clone --no-single-branch "$REMOTE" "$DEST"
git -C "$DEST" cat-file -e "$BASE^{commit}"
git -C "$DEST" switch -c v3 "$BASE"
# Replacing tracked V2 files only within the new v3 working tree is intentional.
git -C "$DEST" rm -r -- .
( cd "$PACKAGE" && tar --exclude='./.git' --exclude='./data' --exclude='./bin' -cf - . ) | ( cd "$DEST" && tar -xf - )
git -C "$DEST" add -A
printf '\nLocal branch prepared; inspect and test before committing. No push performed.\n'
git -C "$DEST" status --short
