#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HOME="$tmp/home"
umask 077
app="$HOME/.local/lib/longbridge-hub-v3"
mkdir -p "$app" "$tmp/bin"
printf 'installed sentinel\n' > "$app/longbridge-hub-v3"
printf 'candidate sentinel\n' > "$tmp/candidate"
export MOCK_ARCH=amd64
case $(uname -m) in aarch64|arm64) MOCK_ARCH=arm64;; esac
cat > "$tmp/bin/go" <<'EOF'
#!/usr/bin/env bash
[[ $1 == version && $2 == -m ]] || exit 1
printf '%s\n' "$3: mock"
printf '\tpath\t%s\n' "${MOCK_PATH:-github.com/One-Piecs/longbridge-hub/v3/live}"
printf '\tbuild\tGOOS=linux\n\tbuild\tGOARCH=%s\n\tbuild\tCGO_ENABLED=0\n' "$MOCK_ARCH"
EOF
chmod +x "$tmp/bin/go"
export PATH="$tmp/bin:$PATH"
digest=$(sha256sum < "$tmp/candidate")
digest=${digest%% *}
script="$here/stage-upgrade.sh"
deny() { if "$@" >/dev/null 2>&1; then echo "unexpected success: $*" >&2; exit 1; fi; }
deny bash "$script" --sha256 "$(printf '%064d' 0)" "$tmp/candidate"
deny env MOCK_PATH=old/v2 bash "$script" --sha256 "$digest" "$tmp/candidate"
[[ ! -e "$app/candidate-$digest" ]]
bash "$script" --sha256 "$digest" "$tmp/candidate"
cmp "$tmp/candidate" "$app/candidate-$digest"
[[ $(stat -c %a "$app/candidate-$digest") == 600 ]]
grep -qx 'installed sentinel' "$app/longbridge-hub-v3"
deny bash "$script" --sha256 "$digest" "$tmp/candidate"
echo 'offline candidate staging tests PASS'
