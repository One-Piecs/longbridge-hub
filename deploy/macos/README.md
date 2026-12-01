# macOS 部署手册

本文档介绍如何在 macOS（Apple Silicon `arm64` 或 Intel `amd64`）上安装、授权并配置 `longbridge-hub` 开机后台常驻运行。

---

## 1. 一键部署（推荐）

仓库内提供了自动化部署脚本 [deploy.sh](deploy.sh)，会自动完成安装/编译、`~/.config/longbridge-hub/hub.env` 初始化（自动生成随机 Token 并探测 Tailscale IP）、`launchd` 开机自启配置以及 `/health` 健康检查：

```bash
# 方式一：使用交叉编译好的二进制（目标机无需安装 Go）
./deploy/macos/deploy.sh --binary dist/longbridge-hub-darwin-arm64 --update-service

# 方式二：本机直接从源码构建部署（需已安装 Go）
./deploy/macos/deploy.sh --update-service
```

首次部署后若 `/health` 提示 `status=auth_required`，按提示执行一次 OAuth 授权并重启服务即可：

```bash
~/.local/bin/longbridge-hub auth --env-file ~/.config/longbridge-hub/hub.env
launchctl kickstart -k "gui/$(id -u)/com.onepiecs.longbridge-hub"
```

---

## 2. 手动安装与配置（备选）

### 准备二进制文件

### 方式一：使用交叉编译好的二进制（推荐）

从发布产物 `dist/` 中选择对应架构：
- Apple Silicon（M1/M2/M3/M4）：`longbridge-hub-darwin-arm64`
- Intel Mac：`longbridge-hub-darwin-amd64`

安装到常用目录（以 `~/.local/bin` 为例）：

```bash
mkdir -p ~/.local/bin
cp dist/longbridge-hub-darwin-arm64 ~/.local/bin/longbridge-hub
chmod +x ~/.local/bin/longbridge-hub
```

> 若从网络下载且触发 macOS Gatekeeper 拦截，可执行一次 `xattr -d com.apple.quarantine ~/.local/bin/longbridge-hub`。

### 方式二：本机直接从源码构建（需已安装 Go）

```bash
make build
mkdir -p ~/.local/bin
cp bin/longbridge-hub ~/.local/bin/longbridge-hub
```

验证版本：

```bash
~/.local/bin/longbridge-hub version
```

---

## 2. 创建配置文件 `hub.env`

创建配置目录与环境变量文件 `~/.config/longbridge-hub/hub.env`：

```bash
mkdir -p ~/.config/longbridge-hub
chmod 700 ~/.config/longbridge-hub
```

生成随机 API Token 并写入配置（如仅在本机使用保持 `127.0.0.1`；如需 Tailscale 内网其他设备访问，可在 `LB_HUB_HOSTS` 中追加本机 Tailscale IP，如 `127.0.0.1,100.x.x.x`）：

```bash
cat > ~/.config/longbridge-hub/hub.env <<EOF
LB_HUB_HOSTS=127.0.0.1
LB_HUB_PORT=44130
LB_HUB_API_TOKEN=$(openssl rand -hex 32)
LB_HUB_RATE_PER_SEC=6
LB_HUB_RATE_BURST=6
LB_HUB_MAX_CONCURRENT=3
LB_HUB_MAX_SUBSCRIPTIONS=480
LB_HUB_UNSUB_GRACE_MS=60000
LB_HUB_AUTH_MODE=auto
LONGBRIDGE_PUSH_CANDLESTICK_MODE=realtime
LONGBRIDGE_LANGUAGE=zh-CN
# 本机位于中国大陆时建议开启 cn 节点以直连 *.longbridge.cn 并获取 A 股实时行情：
LB_HUB_REGION=cn
EOF
chmod 600 ~/.config/longbridge-hub/hub.env
```

> 若本机位于海外且需要通过大陆代理获取 A 股实时行情，请在 `hub.env` 中追加：
> `LB_HUB_SOCKS5_PROXY=socks5://user:pass@100.x.x.x:1080`

---

## 3. 完成一次 OAuth 2.0 授权

```bash
~/.local/bin/longbridge-hub auth --env-file ~/.config/longbridge-hub/hub.env
```

终端会打印授权链接，在浏览器中打开并登录长桥账号完成授权。授权成功后会输出 `Member ID`、`Quote Level` 与已激活行情包，令牌将自动保存至 `~/.longbridge/openapi/tokens/<client_id>`。

---

## 4. 前台试运行与验证

```bash
~/.local/bin/longbridge-hub serve --env-file ~/.config/longbridge-hub/hub.env
```

另开一个终端验证健康状态：

```bash
curl -fsS http://127.0.0.1:44130/health
```

确认返回 `"status":"ok"` 且 `"upstream":{"ready":true,...}` 后，按 `Ctrl+C` 停止前台进程，继续配置后台开机自启。

---

## 5. 配置 `launchd` 开机后台自启

创建日志目录并写入 LaunchAgent 配置 `~/Library/LaunchAgents/com.onepiecs.longbridge-hub.plist`（注意将下面路径中的 `/Users/<你的用户名>` 替换为实际路径，可用 `echo $HOME` 查看）：

```bash
mkdir -p ~/Library/LaunchAgents ~/.local/state/longbridge-hub
cat > ~/Library/LaunchAgents/com.onepiecs.longbridge-hub.plist <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>com.onepiecs.longbridge-hub</string>
  <key>ProgramArguments</key>
  <array>
    <string>${HOME}/.local/bin/longbridge-hub</string>
    <string>serve</string>
    <string>--env-file</string>
    <string>${HOME}/.config/longbridge-hub/hub.env</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>${HOME}/.local/state/longbridge-hub/stdout.log</string>
  <key>StandardErrorPath</key>
  <string>${HOME}/.local/state/longbridge-hub/stderr.log</string>
</dict>
</plist>
EOF
```

加载并立即启动服务：

```bash
launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.onepiecs.longbridge-hub.plist
launchctl kickstart -k "gui/$(id -u)/com.onepiecs.longbridge-hub"
```

### 常用运维命令

```bash
# 查看运行状态
launchctl print "gui/$(id -u)/com.onepiecs.longbridge-hub" | head -n 30

# 重启服务（修改 hub.env 后使用）
launchctl kickstart -k "gui/$(id -u)/com.onepiecs.longbridge-hub"

# 查看实时日志
tail -f ~/.local/state/longbridge-hub/stdout.log ~/.local/state/longbridge-hub/stderr.log

# 停止并卸载服务
launchctl bootout "gui/$(id -u)" ~/Library/LaunchAgents/com.onepiecs.longbridge-hub.plist
```

---

## 6. 接入 `trend-workbench`

- 若本机同时运行 `trend-workbench`：桌面端会自动探测 `~/.config/longbridge-hub/hub.env` 并连接 `127.0.0.1:44130`，无需额外配置。
- 若供其他设备（如通过 Tailscale）连接：确保 `LB_HUB_HOSTS` 包含本机 Tailscale IP，并在客户端的 `~/.config/trend-workbench/hub.env` 中填写：
  ```ini
  TREND_WORKBENCH_LONGBRIDGE_HUB_URL=http://<mac-tailscale-ip>:44130
  TREND_WORKBENCH_LONGBRIDGE_HUB_TOKEN=<你的_LB_HUB_API_TOKEN>
  ```
