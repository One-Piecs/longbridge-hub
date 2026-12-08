# Windows PowerShell 5.1, non-elevated. Register an on-demand task, never start it.
[CmdletBinding()]
param()
$ErrorActionPreference = 'Stop'
if ($args.Count -ne 0 -or $PSVersionTable.PSEdition -ne 'Desktop' -or [Environment]::OSVersion.Platform -ne 'Win32NT') { throw 'Requires Windows PowerShell 5.1' }
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$principal = New-Object Security.Principal.WindowsPrincipal($identity)
if ($principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run non-elevated' }
$base = [Environment]::GetFolderPath('LocalApplicationData')
$app = Join-Path $base 'longbridge-hub-v3'
$bin = Join-Path $app 'longbridge-hub-v3.exe'
$config = Join-Path $app 'hub.env'
foreach ($p in @($base,$app,$bin,$config)) {
    $item = Get-Item -LiteralPath $p
    if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Reparse point refused' }
}
if ((Get-Acl -LiteralPath $app).AreAccessRulesProtected -ne $true) { throw 'Expected independent protected installation ACL' }
$task = 'longbridge-hub-v3'
if (Get-ScheduledTask -TaskName $task -TaskPath '\' -ErrorAction SilentlyContinue) { throw 'Existing task refused' }
# V2 task names can differ. The operator must stop every other account owner.
& $bin doctor-config $config
if ($LASTEXITCODE -ne 0) { throw 'Offline config check failed' }
$action = New-ScheduledTaskAction -Execute $bin -Argument ('serve-config "' + $config + '"') -WorkingDirectory $app
$p = New-ScheduledTaskPrincipal -UserId $identity.Name -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero)
Register-ScheduledTask -TaskName $task -TaskPath '\' -Action $action -Principal $p -Settings $settings -Description 'Longbridge Hub V3 alpha; explicit on-demand start only' | Out-Null
Write-Host 'V3 task registered without trigger or start. Verify all account owners stopped before explicit start.'
