<#
.SYNOPSIS
Windows 一键部署/更新脚本：安装 longbridge-hub 并注册任务计划程序开机后台自启。

.EXAMPLE
.\deploy\windows\deploy.ps1 -Binary .\dist\longbridge-hub-windows-amd64.exe -UpdateTask
#>
[CmdletBinding()]
param(
    [string]$Binary = "",
    [string]$InstallDir = "C:\longbridge-hub",
    [ValidateRange(1024, 65535)]
    [int]$Port = 44130,
    [ValidateSet("cn", "global")]
    [string]$Region = "cn",
    [string]$TaskName = "LongbridgeHub",
    [switch]$SkipTests,
    [switch]$UpdateTask,
    [switch]$NoRestart
)

$ErrorActionPreference = "Stop"

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$installBin = Join-Path $InstallDir "longbridge-hub.exe"
$envFile = Join-Path $InstallDir "hub.env"
$logFile = Join-Path $InstallDir "hub.log"
$startCmd = Join-Path $InstallDir "start-hub.cmd"
$runHiddenVbs = Join-Path $InstallDir "run-hidden.vbs"

New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null

if ($Binary -ne "") {
    Write-Host "[1/3] 安装预编译二进制到 $installBin..."
    if (-not (Test-Path -LiteralPath $Binary -PathType Leaf)) {
        throw "找不到二进制文件: $Binary"
    }
    $tmpBin = "$installBin.tmp.$PID"
    Copy-Item -LiteralPath $Binary -Destination $tmpBin -Force
    Unblock-File -LiteralPath $tmpBin -ErrorAction SilentlyContinue
    Move-Item -LiteralPath $tmpBin -Destination $installBin -Force
} else {
    Write-Host "[1/3] 从源码构建静态 Go 二进制..."
    if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
        throw "未找到 Go 工具链。请传入 -Binary <预编译exe路径> 或安装 Go >= 1.24。"
    }
    Push-Location $repoRoot
    try {
        if (-not $SkipTests) {
            Write-Host "运行 go test -count=1 ./..."
            & go test -count=1 ./...
            if ($LASTEXITCODE -ne 0) { throw "go test 失败（退出码 $LASTEXITCODE）" }
        } else {
            Write-Host "跳过测试（-SkipTests）"
        }

        $version = "dev"
        $commit = "none"
        if (Get-Command git -ErrorAction SilentlyContinue) {
            $v = (& git describe --tags --always --dirty 2>$null)
            if ($LASTEXITCODE -eq 0 -and $v) { $version = $v.Trim() }
            $c = (& git rev-parse --short HEAD 2>$null)
            if ($LASTEXITCODE -eq 0 -and $c) { $commit = $c.Trim() }
        }
        $buildDate = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
        $ldflags = "-s -w -X main.version=$version -X main.commit=$commit -X main.buildDate=$buildDate"

        $env:CGO_ENABLED = "0"
        $tmpBin = "$installBin.tmp.$PID"
        & go build -trimpath -ldflags="$ldflags" -o $tmpBin ./cmd/longbridge-hub
        if ($LASTEXITCODE -ne 0) { throw "go build 失败（退出码 $LASTEXITCODE）" }
        Move-Item -LiteralPath $tmpBin -Destination $installBin -Force
    } finally {
        Pop-Location
    }
}

$installedVer = & $installBin version
Write-Host "已安装 $installedVer"

if ($NoRestart) {
    Write-Host "[2/3] 跳过任务计划更新与重启（-NoRestart）"
    exit 0
}

Write-Host "[2/3] 初始化 hub.env 并配置任务计划程序 ($TaskName)..."
$utf8NoBom = New-Object System.Text.UTF8Encoding($false)

if (-not (Test-Path -LiteralPath $envFile -PathType Leaf)) {
    $hosts = "127.0.0.1"
    if (Get-Command tailscale -ErrorAction SilentlyContinue) {
        $tsIp = (& tailscale ip -4 2>$null | Select-Object -First 1)
        if ($tsIp) {
            $hosts = "127.0.0.1,$($tsIp.Trim())"
        }
    }
    $bytes = New-Object byte[] 32
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    $apiToken = -join ($bytes | ForEach-Object { $_.ToString("x2") })

    $envContent = @"
LB_HUB_HOSTS=$hosts
LB_HUB_PORT=$Port
LB_HUB_API_TOKEN=$apiToken
LB_HUB_RATE_PER_SEC=6
LB_HUB_RATE_BURST=6
LB_HUB_MAX_CONCURRENT=3
LB_HUB_MAX_SUBSCRIPTIONS=480
LB_HUB_UNSUB_GRACE_MS=60000
LB_HUB_AUTH_MODE=auto
LONGBRIDGE_PUSH_CANDLESTICK_MODE=realtime
LONGBRIDGE_LANGUAGE=zh-CN
LB_HUB_REGION=$Region
"@
    [System.IO.File]::WriteAllText($envFile, $envContent + "`n", $utf8NoBom)
    Write-Host "已初始化 $envFile (hosts=$hosts, port=$Port, region=$Region)"
} else {
    Write-Host "保留现有配置文件 $envFile"
    $portLine = Get-Content -LiteralPath $envFile | Where-Object { $_ -match '^\s*LB_HUB_PORT\s*=\s*(\d+)\s*$' } | Select-Object -Last 1
    if ($portLine -match '(\d+)') {
        $Port = [int]$Matches[1]
    }
}

if (-not (Test-Path -LiteralPath $startCmd -PathType Leaf) -or $UpdateTask) {
    $cmdContent = "@echo off`r`ncd /d `"$InstallDir`"`r`n`"$installBin`" serve --env-file `"$envFile`" >> `"$logFile`" 2>&1`r`n"
    [System.IO.File]::WriteAllText($startCmd, $cmdContent, [System.Text.Encoding]::ASCII)
}

if (-not (Test-Path -LiteralPath $runHiddenVbs -PathType Leaf) -or $UpdateTask) {
    $vbsContent = "CreateObject(`"WScript.Shell`").Run `"cmd.exe /c `"`"$startCmd`"`"`", 0, False`r`n"
    [System.IO.File]::WriteAllText($runHiddenVbs, $vbsContent, [System.Text.Encoding]::ASCII)
}

$existingTask = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
if ($null -eq $existingTask -or $UpdateTask) {
    $action = New-ScheduledTaskAction -Execute "wscript.exe" -Argument "//B //Nologo `"$runHiddenVbs`""
    $trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
    $settings = New-ScheduledTaskSettingsSet `
        -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries `
        -ExecutionTimeLimit (New-TimeSpan -Days 0) `
        -RestartCount 3 `
        -RestartInterval (New-TimeSpan -Minutes 1)

    Register-ScheduledTask `
        -TaskName $TaskName `
        -Action $action `
        -Trigger $trigger `
        -Settings $settings `
        -Description "Longbridge OpenAPI 行情网关 (US/HK/CN)" `
        -Force | Out-Null
    Write-Host "已注册任务计划 $TaskName"
} else {
    Write-Host "保留现有任务计划 $TaskName（如需覆盖请传入 -UpdateTask）"
}

# 停止已有进程并重新拉起
Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
Get-Process -Name "longbridge-hub" -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
Start-Sleep -Milliseconds 300
Start-ScheduledTask -TaskName $TaskName

Write-Host "[3/3] 校验健康检查接口 http://127.0.0.1:$Port/health..."
$health = $null
for ($i = 0; $i -lt 20; $i++) {
    try {
        $health = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/health" -TimeoutSec 2
        if ($null -ne $health) { break }
    } catch {
        Start-Sleep -Milliseconds 500
    }
}

if ($null -eq $health) {
    Write-Error "健康检查失败: http://127.0.0.1:$Port/health（请检查日志 $logFile）"
    exit 1
}

if ($health.status -notin @("ok", "auth_required")) {
    $raw = $health | ConvertTo-Json -Depth 6 -Compress
    Write-Error "异常健康状态: $raw"
    exit 1
}

$authMode = if ($health.upstream) { $health.upstream.authMode } else { "unknown" }
Write-Host "健康检查通过: status=$($health.status) authMode=$authMode uptimeSec=$($health.uptimeSec)"
if ($health.status -eq "auth_required") {
    Write-Host "提示: 尚未完成长桥 OAuth/API Key 授权，请运行以下命令完成授权并重启任务:"
    Write-Host "  `"$installBin`" auth --env-file `"$envFile`""
    Write-Host "  Stop-ScheduledTask -TaskName `"$TaskName`"; Start-ScheduledTask -TaskName `"$TaskName`""
}
