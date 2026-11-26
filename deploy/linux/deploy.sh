#!/usr/bin/env bash
# Deploy/update longbridge-hub (Go single binary) on Linux with a user-level systemd service.
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"

port="${LB_HUB_PORT:-44130}"
service_name="${SERVICE_NAME:-longbridge-hub}"
install_bin="${INSTALL_BIN:-${root}/bin/longbridge-hub}"
binary_src=""
skip_tests=0
update_service=0
no_restart=0

usage() {
  cat <<'EOF'
Usage: ./deploy/linux/deploy.sh [options]

Options:
  --binary <path>       Install a prebuilt static Linux binary directly (no Go required on target)
  --install-bin <path>  Destination executable path (default: <repo>/bin/longbridge-hub)
  --port <port>         Port override in initial hub.env (1024..65535, default: 44130)
  --service <name>      systemd --user service name (default: longbridge-hub)
  --skip-tests          Skip `go test ./...` when building from source
  --update-service      Overwrite existing ~/.config/systemd/user/<service>.service
  --no-restart          Build/install only; skip systemd unit update and restart
  -h, --help            Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --binary)
      [[ $# -ge 2 ]] || { echo "Missing value for --binary" >&2; exit 1; }
      binary_src="$2"
      shift 2
      ;;
    --install-bin)
      [[ $# -ge 2 ]] || { echo "Missing value for --install-bin" >&2; exit 1; }
      install_bin="$2"
      shift 2
      ;;
    --port)
      [[ $# -ge 2 ]] || { echo "Missing value for --port" >&2; exit 1; }
      port="$2"
      shift 2
      ;;
    --service)
      [[ $# -ge 2 ]] || { echo "Missing value for --service" >&2; exit 1; }
      service_name="$2"
      shift 2
      ;;
    --skip-tests)
      skip_tests=1
      shift
      ;;
    --update-service)
      update_service=1
      shift
      ;;
    --no-restart)
      no_restart=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if ! [[ "$port" =~ ^[0-9]+$ ]] || (( port < 1024 || port > 65535 )); then
  echo "Invalid port: $port (must be an integer in 1024..65535)" >&2
  exit 1
fi

if [[ "$(uname -s)" != "Linux" ]]; then
  echo "This deployment script targets Linux hosts only." >&2
  exit 1
fi

mkdir -p "$(dirname "$install_bin")"

if [[ -n "$binary_src" ]]; then
  echo "[1/3] Installing prebuilt binary to ${install_bin}..."
  [[ -f "$binary_src" ]] || { echo "Binary not found: $binary_src" >&2; exit 1; }
  tmp_bin="${install_bin}.tmp.$$"
  cp "$binary_src" "$tmp_bin"
  chmod 755 "$tmp_bin"
  mv -f "$tmp_bin" "$install_bin"
else
  echo "[1/3] Building static Go binary locally..."
  command -v go >/dev/null 2>&1 || {
    echo "Go toolchain not found on this host. Pass --binary <prebuilt-path> or install Go >= 1.24." >&2
    exit 1
  }
  if [[ "$skip_tests" -eq 0 ]]; then
    echo "Running go test ./..."
    go test -count=1 ./...
  else
    echo "Skipping tests (--skip-tests)"
  fi
  version="$(git describe --tags --always --dirty 2>/dev/null || echo dev)"
  commit="$(git rev-parse --short HEAD 2>/dev/null || echo none)"
  build_date="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  ldflags="-s -w -X main.version=${version} -X main.commit=${commit} -X main.buildDate=${build_date}"
  tmp_bin="${install_bin}.tmp.$$"
  CGO_ENABLED=0 go build -trimpath -ldflags="$ldflags" -o "$tmp_bin" ./cmd/longbridge-hub
  chmod 755 "$tmp_bin"
  mv -f "$tmp_bin" "$install_bin"
fi

echo "Installed $("$install_bin" version)"

if [[ "$no_restart" -eq 1 ]]; then
  echo "[2/3] Skipping systemd update/restart (--no-restart)"
  exit 0
fi

echo "[2/3] Configuring hub.env and restarting ${service_name}.service..."
for cmd in systemctl curl; do
  command -v "$cmd" >/dev/null 2>&1 || { echo "Missing required command: $cmd" >&2; exit 1; }
done

config_dir="$HOME/.config/longbridge-hub"
env_file="${config_dir}/hub.env"
mkdir -p "$config_dir"
chmod 700 "$config_dir"

gen_hex_token() {
  if command -v openssl >/dev/null 2>&1; then
    openssl rand -hex 32
  else
    head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n'
  fi
}

if [[ ! -f "$env_file" ]]; then
  tailscale_ip=""
  if command -v tailscale >/dev/null 2>&1; then
    tailscale_ip="$(tailscale ip -4 2>/dev/null | head -n 1 || true)"
  fi
  hosts="127.0.0.1"
  if [[ -n "$tailscale_ip" ]]; then
    hosts="127.0.0.1,${tailscale_ip}"
  fi
  api_token="$(gen_hex_token)"
  umask 077
  cat > "$env_file" <<EOF
LB_HUB_HOSTS=${hosts}
LB_HUB_PORT=${port}
LB_HUB_API_TOKEN=${api_token}
LB_HUB_RATE_PER_SEC=6
LB_HUB_RATE_BURST=6
LB_HUB_MAX_CONCURRENT=3
LB_HUB_MAX_SUBSCRIPTIONS=480
LB_HUB_UNSUB_GRACE_MS=60000
LB_HUB_AUTH_MODE=auto
LONGBRIDGE_PUSH_CANDLESTICK_MODE=realtime
LONGBRIDGE_LANGUAGE=zh-CN
EOF
  chmod 600 "$env_file"
  echo "Initialized ${env_file} (hosts=${hosts}, port=${port})"
else
  echo "Keeping existing ${env_file}"
  configured_port="$(grep -E '^LB_HUB_PORT=' "$env_file" | tail -n 1 | cut -d= -f2- | tr -d '[:space:]' || true)"
  if [[ "$configured_port" =~ ^[0-9]+$ ]]; then
    port="$configured_port"
  fi
fi

export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
unit_dir="$HOME/.config/systemd/user"
unit_file="${unit_dir}/${service_name}.service"
mkdir -p "$unit_dir"

if [[ ! -f "$unit_file" || "$update_service" -eq 1 ]]; then
  cat > "$unit_file" <<EOF
[Unit]
Description=longbridge-hub · Longbridge OpenAPI 行情网关 (US/HK/CN)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${root}
Environment=PATH=/usr/local/bin:/usr/bin:/bin
EnvironmentFile=${env_file}
ExecStart=${install_bin} serve
Restart=always
RestartSec=5
KillSignal=SIGTERM
TimeoutStopSec=15

[Install]
WantedBy=default.target
EOF
  echo "Wrote ${unit_file}"
else
  echo "Keeping existing ${unit_file} (pass --update-service to rewrite)"
fi

systemctl --user daemon-reload
systemctl --user enable "${service_name}.service"
systemctl --user restart "${service_name}.service"

if command -v loginctl >/dev/null 2>&1; then
  linger="$(loginctl show-user "$USER" -p Linger --value 2>/dev/null || true)"
  if [[ -n "$linger" && "$linger" != "yes" ]]; then
    echo "Notice: Linger=${linger}. To keep the service running after logout, run: sudo loginctl enable-linger $USER"
  fi
fi

echo "[3/3] Verifying health endpoint on http://127.0.0.1:${port}/health..."
health_json=""
for _ in $(seq 1 20); do
  if health_json="$(curl -fsS --max-time 2 "http://127.0.0.1:${port}/health" 2>/dev/null)"; then
    break
  fi
  sleep 0.5
done

if [[ -z "$health_json" ]]; then
  echo "Health check failed on http://127.0.0.1:${port}/health" >&2
  systemctl --user status "${service_name}.service" --no-pager >&2 || true
  exit 1
fi

if command -v python3 >/dev/null 2>&1; then
  python3 -c '
import json, sys
health = json.loads(sys.argv[1])
status = health.get("status")
if status not in ("ok", "auth_required"):
    raise SystemExit(f"Unexpected health status: {json.dumps(health)}")
auth_mode = (health.get("upstream") or {}).get("authMode")
uptime_sec = health.get("uptimeSec")
print(f"Health status={status} authMode={auth_mode} uptimeSec={uptime_sec}")
if status == "auth_required":
    print("NOTICE: Upstream Longbridge OAuth/API key authorization is not completed yet.")
    print("Run: " + sys.argv[2] + " auth && systemctl --user restart " + sys.argv[3] + ".service")
' "$health_json" "$install_bin" "$service_name"
else
  echo "$health_json" | grep -qE '"status":"(ok|auth_required)"' || {
    echo "Unexpected health response: $health_json" >&2
    exit 1
  }
  echo "Health verified: $health_json"
fi
