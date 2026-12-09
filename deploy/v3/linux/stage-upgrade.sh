#!/usr/bin/env bash
# Stage an immutable candidate beside the installed binary; never activate it.
set -euo pipefail
umask 077
fail() { printf 'V3 stage: %s\n' "$*" >&2; exit 1; }
prebuilt=0
if [[ ${1:-} == --prebuilt ]]; then prebuilt=1; shift; fi
[[ $# == 3 && $1 == --sha256 && $2 =~ ^[0-9a-f]{64}$ ]] || fail 'usage: bash deploy/v3/linux/stage-upgrade.sh --sha256 <trusted-digest> <candidate-binary>'
[[ $(uname -s) == Linux && $(id -u) != 0 ]] || fail 'non-root Linux only'
[[ ${HOME:-} == /* && "$HOME" != / ]] || fail 'absolute non-root HOME required'
digest=$2
candidate=$3
app="$HOME/.local/lib/longbridge-hub-v3"
for p in "$HOME/.local" "$HOME/.local/lib" "$app"; do
  [[ ! -L "$p" ]] || fail "symlinked installation path: $p"
done
[[ -d "$app" && -O "$app" && $(stat -c %a "$app") == 700 ]] || fail 'expected private installed V3 app directory'
[[ -f "$app/longbridge-hub-v3" && ! -L "$app/longbridge-hub-v3" && -O "$app/longbridge-hub-v3" ]] || fail 'installed V3 binary missing'
[[ -f "$candidate" && ! -L "$candidate" && -s "$candidate" ]] || fail 'expected regular nonempty candidate'
if (( ! prebuilt )); then command -v go >/dev/null || fail 'Go required for legacy metadata inspection'; fi
case $(uname -m) in
  x86_64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) fail 'unsupported host architecture' ;;
esac
stage=$(mktemp "$app/.candidate.XXXXXXXX")
trap 'rm -f -- "$stage"' EXIT
if (( prebuilt )); then
  rm -- "$stage"
  bash "$(dirname "${BASH_SOURCE[0]}")/verify-prebuilt.sh" "$digest" "$candidate" "$stage"
else
install -m 600 -- "$candidate" "$stage"
actual=$(sha256sum < "$stage")
[[ ${actual%% *} == "$digest" ]] || fail 'SHA-256 mismatch'
info=$(go version -m "$stage") || fail 'cannot read candidate build metadata'
grep -Fxq $'\tpath\tgithub.com/One-Piecs/longbridge-hub/v3/live' <<< "$info" || fail 'not V3 live module'
grep -Fxq $'\tbuild\tGOOS=linux' <<< "$info" || fail 'not Linux binary'
grep -Fxq $'\tbuild\tGOARCH='"$arch" <<< "$info" || fail 'wrong architecture'
grep -Fxq $'\tbuild\tCGO_ENABLED=0' <<< "$info" || fail 'not a CGO-disabled candidate'
fi
# Keep staged copies non-executable. No active binary, config or DB changes.
ln -T -- "$stage" "$app/candidate-$digest" || fail 'candidate already staged or link failed'
printf 'Verified candidate staged (not activated): %s\n' "$app/candidate-$digest"
