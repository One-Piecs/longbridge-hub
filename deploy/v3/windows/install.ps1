# Windows PowerShell 5.1, non-elevated, Windows amd64. First install only.
[CmdletBinding()]
param([string]$Binary, [string]$Sha256)
$ErrorActionPreference = 'Stop'
if ($args.Count -ne 0 -or $PSVersionTable.PSEdition -ne 'Desktop' -or
    [Environment]::OSVersion.Platform -ne 'Win32NT' -or
    $env:PROCESSOR_ARCHITECTURE -ne 'AMD64') { throw 'Requires Windows PowerShell 5.1 amd64' }
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$principal = New-Object Security.Principal.WindowsPrincipal($identity)
if ($principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run non-elevated' }
$base = [Environment]::GetFolderPath('LocalApplicationData')
if (-not [IO.Path]::IsPathRooted($base)) { throw 'LocalAppData unavailable' }
if ((Get-Item -LiteralPath $base).Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Reparse-point base refused' }
$app = Join-Path $base 'longbridge-hub-v3'
$data = Join-Path $app 'data'
if (Test-Path -LiteralPath $app) { throw 'Existing V3 directory refused; no adoption or overwrite' }
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
if (-not (Select-String -LiteralPath (Join-Path $root 'live\go.mod') -Pattern '^module github\.com/One-Piecs/longbridge-hub/v3/live$' -Quiet)) { throw 'Not V3 live module' }
if ([bool]$Binary -ne [bool]$Sha256 -or ($Binary -and $Sha256 -cnotmatch '^[0-9a-f]{64}$')) { throw 'Specify Binary and trusted lowercase Sha256 together' }
if (-not $Binary) { Get-Command go -ErrorAction Stop | Out-Null }
# Explicit private DACL from directory creation; children inherit only user and SYSTEM.
$acl = New-Object Security.AccessControl.DirectorySecurity
$acl.SetAccessRuleProtection($true, $false)
$acl.SetOwner($identity.User)
$inheritance = [Security.AccessControl.InheritanceFlags]'ContainerInherit,ObjectInherit'
foreach ($sid in @($identity.User, (New-Object Security.Principal.SecurityIdentifier('S-1-5-18')))) {
    $rule = New-Object Security.AccessControl.FileSystemAccessRule($sid, 'FullControl', $inheritance, 'None', 'Allow')
    $acl.AddAccessRule($rule)
}
# Requires a trusted, private LocalAppData and no competing installation.
[IO.Directory]::CreateDirectory($app, $acl) | Out-Null
[IO.Directory]::CreateDirectory($data, $acl) | Out-Null
$bin = Join-Path $app 'longbridge-hub-v3.exe'
if ($Binary) {
    $stage=Join-Path $app ('.candidate-'+[Guid]::NewGuid().ToString('N')+'.exe')
    try {
        & (Join-Path $PSScriptRoot 'verify-prebuilt.ps1') -Binary $Binary -Sha256 $Sha256 -Destination $stage
        [IO.File]::Move($stage,$bin)
    } finally { if (Test-Path -LiteralPath $stage) { Remove-Item -LiteralPath $stage -Force } }
} else {
$previous = @{}
foreach ($key in @('CGO_ENABLED','GOOS','GOARCH')) { $previous[$key] = [Environment]::GetEnvironmentVariable($key,'Process') }
Push-Location (Join-Path $root 'live')
try {
    $env:CGO_ENABLED = '0'; $env:GOOS = 'windows'; $env:GOARCH = 'amd64'
    & go build -mod=readonly -trimpath -o $bin .
    if ($LASTEXITCODE -ne 0) { throw 'V3 build failed; inspect partial private installation' }
} finally {
    Pop-Location
    foreach ($key in $previous.Keys) { [Environment]::SetEnvironmentVariable($key,$previous[$key],'Process') }
}
}
$rng = [Security.Cryptography.RandomNumberGenerator]::Create()
try {
    $bytes = New-Object byte[] 32
    $rng.GetBytes($bytes)
    $token = [BitConverter]::ToString($bytes).Replace('-','').ToLowerInvariant()
} finally { $rng.Dispose() }
$config = Join-Path $app 'hub.env'
$lines = @('LB_CLIENT_ID=', "LB_HUB_TOKEN=$token", "LB_HUB_DATA=$data", 'LB_HUB_PERSIST=0', 'LB_HUB_PERSIST_ALLOWED=0')
[IO.File]::WriteAllLines($config, $lines, (New-Object Text.UTF8Encoding($false)))
Remove-Variable token,lines,bytes
Write-Host 'V3 alpha installed in LocalAppData. No task registered, started, or enabled. No OAuth/provider calls.'
Write-Host 'Read deploy/v3/windows/README.md before registration. Existing data/configuration not adopted.'
