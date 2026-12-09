#!/usr/bin/env bash
# Sourced only by manage-service.sh with the V3 operation lock held.
# No data restore, cross-schema upgrade or provider probe.
upgrade_hash(){ local h; h=$(sha256sum < "$1") || return 1; printf '%s' "${h%% *}"; }
factor_present(){ [[ -e "$data/factors.db" || -L "$data/factors.db" ]]; }
market_snapshot(){
  local p suffix market=absent factor
  for p in "$data/market.db" "$data/factors.db"; do
    for suffix in -wal -shm -journal; do
      [[ ! -e "$p$suffix" && ! -L "$p$suffix" ]] || return 1
    done
    if [[ -e "$p" || -L "$p" ]]; then
      [[ ! -L "$p" ]] && private "$p" 600 || return 1
    fi
  done
  if [[ -f "$data/market.db" ]]; then market=$(upgrade_hash "$data/market.db") || return 1; fi
  if factor_present; then
    [[ "$market" != absent ]] || return 1
    factor=$(upgrade_hash "$data/factors.db") || return 1
    printf '%s:%s' "$market" "$factor"
  else printf '%s' "$market"; fi
}
# Write a private, durable, fixed-format journal; never source it.
journal_write(){
  python3 "$here/upgrade-journal.py" write "$journal" "$old" "$target" "$prior" "$permit" "$snapshot"
}
journal_clear(){ python3 "$here/upgrade-journal.py" clear "$journal"; }
journal_read(){
  local record
  record=$(python3 "$here/upgrade-journal.py" read "$journal") || return 1
  IFS=' ' read -r old target prior permit snapshot <<< "$record"
}
transaction_switch(){
  local to=$1 dest
  local args=(--sha256 "$to" --expect-market "${snapshot%%:*}")
  if [[ "$snapshot" != absent ]]; then
    [[ "$permit" == 1 ]] || return 1
    if [[ "$snapshot" == *:* ]]; then
      # Paired backups must live outside the data/config/app trees.
      dest=$(mktemp -d "$HOME/.longbridge-hub-v3-pair.XXXXXXXX") || return 1
      args+=(--expect-factor "${snapshot#*:}" --backup "$dest/pair")
      printf 'Local paired backup destination: %s\n' "$dest/pair"
    else
      dest=$(mktemp -d "$data/pre-switch.XXXXXXXX") || return 1
      args+=(--backup "$dest/market")
      printf 'Local backup destination: %s\n' "$dest/market"
    fi
  fi
  bash "$here/switch-binary.sh" "${args[@]}"
}
restore_prior(){
  case "$prior" in
    inactive) stop_service;;
    auth_required) (start_service);;
    ok) (start_service require-auth);;
    *) return 1;;
  esac
}
# Recovery is deliberately rollback-only. Never replace market data with
# a stale backup or switch binaries after a candidate mutated the database.
recover_upgrade(){
  local old target prior permit snapshot current actual
  journal_read || fail 'missing or invalid upgrade journal'
  v2_stopped || fail 'V2 or other owner conflict; recovery deferred'
  current=$(upgrade_hash "$bin") || fail 'cannot hash installed binary'
  if [[ "$current" == "$target" ]]; then
    stop_service || fail 'stop not confirmed; recovery deferred'
    [[ "$snapshot" != pending ]] || fail 'unknown pre-switch snapshot; recovery deferred'
    actual=$(market_snapshot) || fail 'database or factor state uncertain; recovery deferred'
    [[ "$actual" == "$snapshot" ]] || fail 'database changed after activation; automatic rollback refused'
    transaction_switch "$old" || fail 'rollback switch failed; journal retained'
  elif [[ "$current" != "$old" ]]; then
    fail 'installed binary matches neither recorded digest; recovery deferred'
  fi
  [[ $(upgrade_hash "$bin") == "$old" ]] || fail 'previous binary not restored'
  restore_prior || fail 'previous service state not restored; journal retained'
  journal_clear || fail 'cannot clear recovery journal'
  echo 'Previous binary and service state restored. No database restore performed.'
}
managed_switch(){
  local target=$1 candidate=$2 permit=$3 old prior snapshot=pending current out rc staged
  v2_stopped || fail 'stop V2 and every other account owner first'
  if [[ -e "$data/market.db" || -L "$data/market.db" ]]; then
    [[ "$permit" == 1 ]] || fail 'existing market requires --permit-backup'
  fi
  old=$(upgrade_hash "$bin") || fail 'cannot hash current binary'
  [[ "$old" != "$target" ]] || fail 'candidate already active'
  [[ $(timeout 5 env -i PATH=/usr/bin:/bin "$bin" schema-version) == 6 ]] || fail 'current schema unsupported'
  staged="$app/candidate-$target"
  if [[ ! -e "$staged" && ! -L "$staged" ]]; then
    [[ -n "$candidate" ]] || fail 'rollback candidate missing'
    bash "$here/stage-upgrade.sh" --prebuilt --sha256 "$target" "$candidate" || fail 'candidate verification failed'
  fi
  [[ ! -L "$staged" ]] && private "$staged" 600 && [[ $(upgrade_hash "$staged") == "$target" ]] || fail 'invalid staged candidate'
  # Revalidate a staged copy (including retained rollback binaries) before
  # service interruption, not merely after the stop.
  (
    check=$(mktemp -d "$app/.upgrade-verify.XXXXXXXX") || exit 1
    trap 'rm -rf -- "$check"' EXIT
    bash "$here/verify-prebuilt.sh" "$target" "$staged" "$check/candidate" || exit 1
    if factor_present; then
      [[ -f "$data/market.db" && ! -L "$data/market.db" ]] || exit 1
      [[ "$permit" == 1 ]] || exit 1
      chmod 700 "$check/candidate" || exit 1
      bash "$here/factor-compatible.sh" "$bin" "$check/candidate" || exit 1
    fi
  ) || fail 'staged candidate identity or factor compatibility check failed'
  current=$(state) || fail 'cannot inspect prior service state'
  case "$current" in
    inactive|failed) prior=inactive;;
    active)
      if out=$(bash "$here/check-service.sh"); then prior=ok
      else
        rc=$?
        [[ "$rc" == 2 ]] && python3 -c 'import json,sys; assert json.load(sys.stdin)["authenticated_status"]=="auth_required"' <<< "$out" || fail 'prior service unhealthy'
        prior=auth_required
      fi;;
    *) fail 'service transitioning';;
  esac
  journal_write || fail 'cannot persist upgrade intent'
  stop_service || fail 'stop not confirmed; journal retained'
  if ! (preflight); then recover_upgrade; fail 'preflight failed'; fi
  snapshot=$(market_snapshot) || { recover_upgrade; fail 'database not quiescent'; }
  if [[ "$snapshot" != absent && "$permit" != 1 ]]; then recover_upgrade; fail 'market backup permission required'; fi
  journal_write || fail 'cannot persist database snapshot'
  if ! transaction_switch "$target"; then recover_upgrade; fail 'switch failed; previous version restored'; fi
  if ! (preflight); then recover_upgrade; fail 'candidate preflight failed; previous version restored'; fi
  if ! restore_prior; then recover_upgrade; fail 'candidate startup failed; previous version restored'; fi
  [[ $(upgrade_hash "$bin") == "$target" ]] || fail 'candidate digest changed; journal retained'
  journal_clear || fail 'cannot finalize upgrade'
  echo 'Managed same-schema switch complete. Prior service state preserved; market readiness not certified.'
}
