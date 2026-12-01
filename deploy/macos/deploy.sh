#!/usr/bin/env bash
# macOS 一键部署/更新脚本：安装 longbridge-hub 静态二进制并配置 launchd 开机后台自启。
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"

port="${LB_HUB_PORT:-44130}"
label="${LAUNCHD_LABEL:-com.onepiecs.longbridge-hub}"
install_bin="${INSTALL_BIN:-$HOME/.local/bin/longbridge-hub}"
region="${LB_HUB_REGION:-cn}"
binary_src=""
skip_tests=0
update_service=0
no_restart=0

usage() {
  cat <<'EOF'
用法: ./deploy/macos/deploy.sh [选项]

选项:
  --binary <path>       直接安装预编译好的 macOS 静态二进制（目标机无需安装 Go）
  --install-bin <path>  目标可执行文件路径（默认: ~/.local/bin/longbridge-hub）
  --port <port>         首次初始化 hub.env 时使用的端口（1024..65535，默认: 44130）
  --region <cn|global>  首次初始化 hub.env 时的节点区域（默认: cn）
  --label <label>       launchd LaunchAgent 标签（默认: com.onepiecs.longbridge-hub）
  --skip-tests          从源码构建时跳过 `go test ./...`
  --update-service      覆盖已有的 ~/Library/LaunchAgents/<label>.plist
  --no-restart          仅构建/安装二进制，不更新或重启 launchd 服务
  -h, --help            显示此帮助信息
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --binary)
      [[ $# -ge 2 ]] || { echo "缺少 --binary 参数值" >&2; exit 1; }
      binary_src="$2"
      shift 2
      ;;
    --install-bin)
      [[ $# -ge 2 ]] || { echo "缺少 --install-bin 参数值" >&2; exit 1; }
      install_bin="$2"
      shift 2
      ;;
    --port)
      [[ $# -ge 2 ]] || { echo "缺少 --port 参数值" >&2; exit 1; }
      port="$2"
      shift 2
      ;;
    --region)
      [[ $# -ge 2 ]] || { echo "缺少 --region 参数值" >&2; exit 1; }
      region="$2"
      shift 2
      ;;
    --label)
      [[ $# -ge 2 ]] || { echo "缺少 --label 参数值" >&2; exit 1; }
      label="$2"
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
      echo "未知选项: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if ! [[ "$port" =~ ^[0-9]+$ ]] || (( port < 1024 || port > 65535 )); then
  echo "无效端口: $port（需为 1024..65535 整数）" >&2
  exit 1
fi

if [[ "$region" != "cn" && "$region" != "global" ]]; then
  echo "无效区域: $region（请使用 cn 或 global）" >&2
  exit 1
fi

if [[ "$(uname -s)" != "Darwin" ]]; then
  echo "此部署脚本仅适用于 macOS（Darwin）。" >&2
  exit 1
fi

mkdir -p "$(dirname "$install_bin")"

if [[ -n "$binary_src" ]]; then
  echo "[1/3] 安装预编译二进制到 ${install_bin}..."
  [[ -f "$binary_src" ]] || { echo "找不到二进制文件: $binary_src" >&2; exit 1; }
  tmp_bin="${install_bin}.tmp.$$"
  cp "$binary_src" "$tmp_bin"
  chmod 755 "$tmp_bin"
  if command -v xattr >/dev/null 2>&1; then
    xattr -d com.apple.quarantine "$tmp_bin" 2>/dev/null || true
  fi
  mv -f "$tmp_bin" "$install_bin"
else
  echo "[1/3] 从源码构建静态 Go 二进制..."
  command -v go >/dev/null 2>&1 || {
    echo "未找到 Go 工具链。请传入 --binary <预编译路径> 或安装 Go >= 1.24。" >&2
    exit 1
  }
  if [[ "$skip_tests" -eq 0 ]]; then
    echo "运行 go test -count=1 ./..."
    go test -count=1 ./...
  else
    echo "跳过测试（--skip-tests）"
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

echo "已安装 $("$install_bin" version)"

if [[ "$no_restart" -eq 1 ]]; then
  echo "[2/3] 跳过 launchd 更新与重启（--no-restart）"
  exit 0
fi

echo "[2/3] 初始化 hub.env 并配置 launchd 服务 (${label})..."
for cmd in launchctl curl; do
  command -v "$cmd" >/dev/null 2>&1 || { echo "缺少必要命令: $cmd" >&2; exit 1; }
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

detect_tailscale_ip() {
  if command -v tailscale >/dev/null 2>&1; then
    tailscale ip -4 2>/dev/null | head -n 1 || true
  elif [[ -x "/Applications/Tailscale.app/Contents/MacOS/Tailscale" ]]; then
    /Applications/Tailscale.app/Contents/MacOS/Tailscale ip -4 2>/dev/null | head -n 1 || true
  fi
}

if [[ ! -f "$env_file" ]]; then
  tailscale_ip="$(detect_tailscale_ip)"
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
LB_HUB_REGION=${region}
EOF
  chmod 600 "$env_file"
  echo "已初始化 ${env_file} (hosts=${hosts}, port=${port}, region=${region})"
else
  echo "保留现有配置文件 ${env_file}"
  configured_port="$(grep -E '^LB_HUB_PORT=' "$env_file" | tail -n 1 | cut -d= -f2- | tr -d '[:space:]' || true)"
  if [[ "$configured_port" =~ ^[0-9]+$ ]]; then
    port="$configured_port"
  fi
fi

plist_dir="$HOME/Library/LaunchAgents"
plist_file="${plist_dir}/${label}.plist"
state_dir="$HOME/.local/state/longbridge-hub"
mkdir -p "$plist_dir" "$state_dir"

if [[ ! -f "$plist_file" || "$update_service" -eq 1 ]]; then
  cat > "$plist_file" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${label}</string>
  <key>ProgramArguments</key>
  <array>
    <string>${install_bin}</string>
    <string>serve</string>
    <string>--env-file</string>
    <string>${env_file}</string>
  </array>
  <key>WorkingDirectory</key>
  <string>${HOME}</string>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>${state_dir}/stdout.log</string>
  <key>StandardErrorPath</key>
  <string>${state_dir}/stderr.log</string>
</dict>
</plist>
EOF
  echo "已写入 ${plist_file}"
else
  echo "保留现有 ${plist_file}（如需覆盖请传入 --update-service）"
fi

domain="gui/$(id -u)"
launchctl bootout "${domain}/${label}" 2>/dev/null || launchctl bootout "$domain" "$plist_file" 2>/dev/null || true
launchctl bootstrap "$domain" "$plist_file"
launchctl kickstart -k "${domain}/${label}"

echo "[3/3] 校验健康检查接口 http://127.0.0.1:${port}/health..."
health_json=""
for _ in $(seq 1 20); do
  if health_json="$(curl -fsS --max-time 2 "http://127.0.0.1:${port}/health" 2>/dev/null)"; then
    break
  fi
  sleep 0.5
done

if [[ -z "$health_json" ]]; then
  echo "健康检查失败: http://127.0.0.1:${port}/health" >&2
  echo "可查看日志: tail -n 50 ${state_dir}/stderr.log" >&2
  exit 1
fi

if command -v python3 >/dev/null 2>&1; then
  python3 -c '
import json, sys
health = json.loads(sys.argv[1])
status = health.get("status")
if status not in ("ok", "auth_required"):
    raise SystemExit(f"异常健康状态: {json.dumps(health, ensure_ascii=False)}")
auth_mode = (health.get("upstream") or {}).get("authMode")
uptime_sec = health.get("uptimeSec")
print(f"健康检查通过: status={status} authMode={auth_mode} uptimeSec={uptime_sec}")
if status == "auth_required":
    print("提示: 尚未完成长桥 OAuth/API Key 授权，请运行以下命令完成授权并重启服务:")
    print("  " + sys.argv[2] + " auth --env-file " + sys.argv[3])
    print("  launchctl kickstart -k " + sys.argv[4])
' "$health_json" "$install_bin" "$env_file" "${domain}/${label}"
else
  echo "$health_json" | grep -qE '"status":"(ok|auth_required)"' || {
    echo "异常健康检查返回: $health_json" >&2
    exit 1
  }
  echo "健康检查通过: $health_json"
fi
