#!/usr/bin/env bash
# V3 only; no V2 changes.
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
fail(){ echo "V3 macOS: $*" >&2; exit 1; }
[[ $(uname -s) == Darwin && $(uname -m) == arm64 && $(id -u) != 0 ]] || fail 'non-root macOS arm64 required'
case "${1:-}" in
  --version)
    shift; [[ ${1:-} == v3 ]] || fail 'V3 only'; shift
    mode=start
    if [[ $# -gt 0 ]]; then
      case "${@: -1}" in --offline) mode=offline; set -- "${@:1:$#-1}";; --enable) mode=enable; set -- "${@:1:$#-1}";; esac
    fi
    if [[ $# == 1 && $1 == --from-source ]]; then
      bash "$here/install.sh"
    elif [[ $# == 4 && $1 == --binary && $3 == --sha256 ]]; then
      bash "$here/install.sh" "$@"
    else fail 'specify --from-source or --binary FILE --sha256 DIGEST'; fi
    if [[ "$mode" != offline ]]; then python3 "$here/manage-service.py" start; fi
    if [[ "$mode" == enable ]]; then python3 "$here/manage-service.py" enable; fi;;
  --start|--stop|--restart|--auth|--status|--enable|--disable|--uninstall)
    [[ $# == 1 ]] || fail 'unexpected arguments'
    exec python3 "$here/manage-service.py" "${1#--}";;
  *) fail 'use --version v3 --binary FILE --sha256 DIGEST [--offline|--enable], --from-source, or --start|--stop|--restart|--auth|--status|--enable|--disable|--uninstall';;
esac
