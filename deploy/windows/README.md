# Windows 部署手册

本文档介绍如何在 Windows（`x86_64` / `amd64`）上安装、授权并配置 `longbridge-hub` 后台常驻与开机自启。

---

## 1. 一键部署（推荐）

仓库内提供了 PowerShell 自动化部署脚本 [deploy.ps1](deploy.ps1)，会自动完成安装/编译、`C:\longbridge-hub\hub.env` 初始化（自动生成随机 Token 并探测 Tailscale IP）、任务计划程序后台静默开机自启以及 `/health` 健康检查：

```powershell
# 方式一：使用预编译好的二进制（目标机无需安装 Go）
.\deploy\windows\deploy.ps1 -Binary .\dist\longbridge-hub-windows-amd64.exe -UpdateTask

# 方式二：本机直接从源码构建部署（需已安装 Go）
.\deploy\windows\deploy.ps1 -UpdateTask
```

首次部署后若 `/health` 提示 `status=auth_required`，按提示执行一次 OAuth 授权并重启任务即可：

```powershell
C:\longbridge-hub\longbridge-hub.exe auth --env-file C:\longbridge-hub\hub.env
Stop-ScheduledTask -TaskName "LongbridgeHub"; Start-ScheduledTask -TaskName "LongbridgeHub"
```

---

## 2. 手动安装与配置（备选）

### 准备二进制文件

### 方式一：使用交叉编译好的二进制（推荐）

从发布产物 `dist/` 获取 `longbridge-hub-windows-amd64.exe`，放入固定目录（例如 `C:\longbridge-hub\`）并重命名为 `longbridge-hub.exe`：

```powershell
New-Item -ItemType Directory -Force -Path C:\longbridge-hub | Out-Null
Copy-Item .\dist\longbridge-hub-windows-amd64.exe C:\longbridge-hub\longbridge-hub.exe
C:\longbridge-hub\longbridge-hub.exe version
```

### 方式二：本机直接从源码构建（需已安装 Go）

```powershell
New-Item -ItemType Directory -Force -Path C:\longbridge-hub | Out-Null
$env:CGO_ENABLED = "0"
go build -trimpath -ldflags="-s -w" -o C:\longbridge-hub\longbridge-hub.exe .\cmd\longbridge-hub
```

---

## 2. 创建配置文件 `hub.env`

在 PowerShell 中生成随机 `LB_HUB_API_TOKEN` 并创建 `C:\longbridge-hub\hub.env`（如需供 Tailscale 或局域网内其他设备访问，可在 `LB_HUB_HOSTS` 中追加本机内网 IP，如 `127.0.0.1,100.x.x.x`）：

```powershell
$bytes = New-Object byte[] 32
[System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
$token = -join ($bytes | ForEach-Object { $_.ToString("x2") })

$content = @"
LB_HUB_HOSTS=127.0.0.1
LB_HUB_PORT=44130
LB_HUB_API_TOKEN=$token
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
"@
$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
[System.IO.File]::WriteAllText("C:\longbridge-hub\hub.env", $content + "`n", $utf8NoBom)
```

> 若本机位于海外且需要通过大陆代理获取 A 股实时行情，请在 `C:\longbridge-hub\hub.env` 中追加：
> `LB_HUB_SOCKS5_PROXY=socks5://user:pass@100.x.x.x:1080`

---

## 3. 完成一次 OAuth 2.0 授权

在 PowerShell 中执行：

```powershell
C:\longbridge-hub\longbridge-hub.exe auth --env-file C:\longbridge-hub\hub.env
```

终端会打印授权 URL，在浏览器中打开并登录长桥账号完成授权。授权成功后会输出 `Member ID`、`Quote Level` 与已激活行情包：
- OAuth 令牌默认保存至 `%USERPROFILE%\.longbridge\openapi\tokens\<client_id>`。
- 客户端元数据默认保存至 `%USERPROFILE%\.config\longbridge-hub\oauth.json`。

---

## 4. 前台试运行与验证

```powershell
C:\longbridge-hub\longbridge-hub.exe serve --env-file C:\longbridge-hub\hub.env
```

另开一个 PowerShell 窗口验证 `/health`：

```powershell
Invoke-RestMethod http://127.0.0.1:44130/health | ConvertTo-Json -Depth 5
```

确认输出中 `status` 为 `"ok"` 且 `upstream.ready` 为 `true` 后，按 `Ctrl+C` 停止前台进程。

---

## 5. 配置后台常驻与开机自启

### 方案一：Windows 任务计划程序（内置免第三方工具，推荐）

在 PowerShell 中创建一个启动脚本 `C:\longbridge-hub\start-hub.cmd`（用于记录日志），并注册当前用户登录时自动后台运行：

```powershell
@'
@echo off
cd /d C:\longbridge-hub
C:\longbridge-hub\longbridge-hub.exe serve --env-file C:\longbridge-hub\hub.env >> C:\longbridge-hub\hub.log 2>&1
'@ | Set-Content -Path C:\longbridge-hub\start-hub.cmd -Encoding ASCII

$action = New-ScheduledTaskAction -Execute "wscript.exe" -Argument '//B //Nologo C:\longbridge-hub\run-hidden.vbs'
@'
CreateObject("WScript.Shell").Run "cmd.exe /c C:\longbridge-hub\start-hub.cmd", 0, False
'@ | Set-Content -Path C:\longbridge-hub\run-hidden.vbs -Encoding ASCII

$trigger  = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeLimit -Days 0) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)

Register-ScheduledTask -TaskName "LongbridgeHub" -Action $action -Trigger $trigger -Settings $settings -Description "Longbridge OpenAPI 行情网关" -Force
Start-ScheduledTask -TaskName "LongbridgeHub"
```

常用管理命令：

```powershell
# 查看状态
Get-ScheduledTask -TaskName "LongbridgeHub" | Get-ScheduledTaskInfo

# 查看日志
Get-Content C:\longbridge-hub\hub.log -Tail 50 -Wait

# 停止 / 重启
Stop-ScheduledTask -TaskName "LongbridgeHub"
Start-ScheduledTask -TaskName "LongbridgeHub"

# 卸载任务
Unregister-ScheduledTask -TaskName "LongbridgeHub" -Confirm:$false
```

### 方案二：使用 NSSM 注册为 Windows 系统服务（可选）

如果需要在未登录桌面时也自动运行，可使用 [NSSM](https://nssm.cc/)（以管理员身份运行 PowerShell）：

```powershell
nssm install LongbridgeHub "C:\longbridge-hub\longbridge-hub.exe" "serve --env-file C:\longbridge-hub\hub.env"
nssm set LongbridgeHub AppDirectory "C:\longbridge-hub"
nssm set LongbridgeHub AppStdout "C:\longbridge-hub\hub.log"
nssm set LongbridgeHub AppStderr "C:\longbridge-hub\hub.log"
nssm start LongbridgeHub
```

> 注意：若以 `LocalSystem` 账户运行系统服务，OAuth 令牌路径需与执行 `auth` 时的用户一致，或直接在 `hub.env` 中显式配置 `LB_HUB_OAUTH_CONFIG_PATH` / 改用 API Key 方式，或将服务登录账户设为当前 Windows 用户。

---

## 6. 防火墙与接入 `trend-workbench`

- **防火墙（仅在跨机访问时需要）**：若只绑定 `127.0.0.1` 供本机使用无需放行端口；若通过 Tailscale 或局域网提供给其他设备，请在 Windows Defender 防火墙中放行 `44130/TCP`（建议仅限专有网络/Tailscale 网段）。
- **接入 `trend-workbench` 桌面端**：在 `%APPDATA%\TrendWorkbench\hub.env`（或 `%USERPROFILE%\.config\trend-workbench\hub.env`）中写入：
  ```ini
  TREND_WORKBENCH_LONGBRIDGE_HUB_URL=http://127.0.0.1:44130
  TREND_WORKBENCH_LONGBRIDGE_HUB_TOKEN=<你的_LB_HUB_API_TOKEN>
  ```
