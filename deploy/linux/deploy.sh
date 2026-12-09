#!/usr/bin/env bash
# V3 unified deployment entry. Never touches V2. Alpha: offline maintenance.
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")/../v3/linux" && pwd)
fail(){ echo "V3 deploy: $*" >&2; exit 1; }
usage(){ cat <<'EOF'
V3 unified Linux deployment (offline alpha):
  deploy.sh --version v3 --binary FILE --sha256 TRUSTED_DIGEST
  deploy.sh --version v3 --from-source
  deploy.sh --upgrade --binary FILE --sha256 TRUSTED_DIGEST [--permit-backup]
  deploy.sh --rollback --sha256 TRUSTED_PREVIOUS_DIGEST [--permit-backup]
  deploy.sh --status
  deploy.sh --uninstall
Same-schema switches require stopped owners. --permit-backup authorizes a new
private local market backup if data exists. No automatic service start or
cross-schema migration. Uninstall retires only the V3 unit, preserving data,
config and binaries. Never use untrusted artifact digests.
EOF
}
[[ $# -gt 0 ]] || { usage; exit 1; }
case $1 in --help|-h) usage; exit 0;; esac
[[ $(uname -s) == Linux && $(id -u) != 0 && ${HOME:-} == /* && "$HOME" != / ]] || fail 'non-root Linux with absolute HOME required'
op=$1; shift
case "$op" in
  --version)
    [[ ${1:-} == v3 ]] || fail 'this development checkout supports V3 only'; shift
    if [[ $# == 1 && $1 == --from-source ]]; then exec bash "$here/install.sh"; fi
    [[ $# == 4 && $1 == --binary && $3 == --sha256 ]] || fail 'specify --binary FILE --sha256 DIGEST or --from-source'
    exec bash "$here/install.sh" "$@";;
  --status) [[ $# == 0 ]] || fail 'unexpected arguments'; exec bash "$here/check-service.sh";;
  --uninstall) [[ $# == 0 ]] || fail 'unexpected arguments'; exec bash "$here/retire-service.sh" --keep-data;;
  --upgrade|--rollback) ;;
  *) fail 'unknown operation; use --help';;
esac
candidate=
if [[ "$op" == --upgrade ]]; then
  [[ $# -ge 4 && $1 == --binary ]] || fail 'upgrade requires --binary FILE'
  candidate=$2; shift 2
fi
[[ $# -ge 2 && $1 == --sha256 && $2 =~ ^[0-9a-f]{64}$ ]] || fail 'trusted digest required'
digest=$2;shift 2
permit=0
if [[ $# == 1 && $1 == --permit-backup ]]; then permit=1;shift;fi
[[ $# == 0 ]] || fail 'unexpected arguments'
app="$HOME/.local/lib/longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
for p in "$HOME/.local" "$HOME/.local/lib" "$app" "$data"; do [[ ! -L "$p" ]] || fail "symlinked path: $p"; done
for p in "$app" "$data"; do [[ -d "$p" && -O "$p" && $(stat -c %a "$p") == 700 ]] || fail 'private installed V3 directories required';done
state=$(systemctl --user show longbridge-hub-v3.service --property=ActiveState --value) || fail 'cannot inspect service'
[[ "$state" == inactive || "$state" == failed ]] || fail 'stop all V3 owners before offline switch'
for p in "$data/factors.db" "$data/factors.db-wal" "$data/factors.db-shm" "$data/factors.db-journal"; do [[ ! -e "$p" && ! -L "$p" ]] || fail 'factor-aware switch not yet supported'; done
args=(--sha256 "$digest")
if [[ -e "$data/market.db" || -L "$data/market.db" ]]; then
  (( permit )) || fail 'existing data requires --permit-backup'
fi
if [[ -n "$candidate" ]]; then
  staged="$app/candidate-$digest"
  if [[ ! -e "$staged" && ! -L "$staged" ]]; then
    bash "$here/stage-upgrade.sh" --prebuilt --sha256 "$digest" "$candidate"
  fi
fi
if [[ -e "$data/market.db" || -L "$data/market.db" ]]; then
  backup=$(mktemp -d "$data/pre-switch.XXXXXXXX")
  args+=(--backup "$backup/market")
  printf 'Local backup destination: %s\n' "$backup/market"
fi
exec bash "$here/switch-binary.sh" "${args[@]}"
