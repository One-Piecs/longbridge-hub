#!/usr/bin/env bash
# V3 unified deployment entry. Never touches V2.
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")/../v3/linux" && pwd)
fail(){ echo "V3 deploy: $*" >&2; exit 1; }
usage(){ cat <<'EOF'
V3 unified Linux deployment (development alpha):
  deploy.sh --version v3 --binary FILE --sha256 TRUSTED_DIGEST [--offline|--enable]
  deploy.sh --version v3 --from-source [--offline|--enable]
  deploy.sh --upgrade --binary FILE --sha256 TRUSTED_DIGEST [--permit-backup] [--offline]
  deploy.sh --rollback --sha256 TRUSTED_PREVIOUS_DIGEST [--permit-backup] [--offline]
  deploy.sh --recover-upgrade
  deploy.sh --start|--stop|--restart|--enable|--disable|--auth|--status
  deploy.sh --uninstall [--offline]
Managed same-schema switches stop and restore the prior service state. Use
--offline for explicitly stopped owners. --permit-backup authorizes a new
private local market backup if data exists. Install starts the user service
unless --offline; --enable additionally enables it at user-manager startup.
No cross-schema migration. Uninstall retires only the V3 unit, preserving data,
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
    mode=start
    if [[ $# -gt 0 ]]; then
      case "${@: -1}" in --offline) mode=offline; set -- "${@:1:$#-1}";; --enable) mode=enable; set -- "${@:1:$#-1}";; esac
    fi
    if [[ $# == 1 && $1 == --from-source ]]; then
      bash "$here/install.sh"
    else
      [[ $# == 4 && $1 == --binary && $3 == --sha256 ]] || fail 'specify --binary FILE --sha256 DIGEST or --from-source'
      bash "$here/install.sh" "$@"
    fi
    if [[ "$mode" != offline ]]; then
      bash "$here/manage-service.sh" start
      if [[ "$mode" == enable ]]; then bash "$here/manage-service.sh" enable; fi
    fi
    exit 0;;
  --status) [[ $# == 0 ]] || fail 'unexpected arguments'; exec bash "$here/check-service.sh";;
  --start|--stop|--restart|--enable|--disable|--auth|--recover-upgrade)
    [[ $# == 0 ]] || fail 'unexpected arguments'
    exec bash "$here/manage-service.sh" "${op#--}";;
  --uninstall)
    if [[ $# == 1 && $1 == --offline ]]; then
      [[ ! -e "$HOME/.local/lib/longbridge-hub-v3/upgrade.pending" && ! -L "$HOME/.local/lib/longbridge-hub-v3/upgrade.pending" ]] || fail 'pending upgrade; use --recover-upgrade'
      exec bash "$here/retire-service.sh" --keep-data
    fi
    [[ $# == 0 ]] || fail 'unexpected arguments'
    exec bash "$here/manage-service.sh" uninstall;;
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
permit=0; offline=0
while (( $# )); do
  case "$1" in
    --permit-backup) (( ! permit )) || fail 'duplicate permission'; permit=1;;
    --offline) (( ! offline )) || fail 'duplicate offline flag'; offline=1;;
    *) fail 'unexpected arguments';;
  esac
  shift
done
if (( ! offline )); then exec bash "$here/manage-service.sh" switch "$digest" "$candidate" "$permit"; fi
app="$HOME/.local/lib/longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
for p in "$HOME/.local" "$HOME/.local/lib" "$app" "$data"; do [[ ! -L "$p" ]] || fail "symlinked path: $p"; done
for p in "$app" "$data"; do [[ -d "$p" && -O "$p" && $(stat -c %a "$p") == 700 ]] || fail 'private installed V3 directories required';done
guard="$app/service-operation.lock"
if [[ -e "$guard" || -L "$guard" ]]; then
  [[ -f "$guard" && ! -L "$guard" && -O "$guard" && $(stat -c %a "$guard") == 600 && $(stat -c %h "$guard") == 1 ]] || fail 'invalid operation lock'
fi
exec 8>>"$guard"
flock -n 8 || fail 'another service operation is active'
[[ ! -e "$app/upgrade.pending" && ! -L "$app/upgrade.pending" ]] || fail 'pending upgrade; use --recover-upgrade'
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
