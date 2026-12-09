# Managed V3 interactive-user Scheduled Task; never modify V2.
[CmdletBinding()]
param([Parameter(Mandatory=$true)][ValidateSet('register','start','stop','restart','auth','status','enable','disable','uninstall')][string]$Operation)
$ErrorActionPreference='Stop'
if ($PSVersionTable.PSEdition -ne 'Desktop' -or [Environment]::OSVersion.Platform -ne 'Win32NT') { throw 'Requires Windows PowerShell 5.1' }
$identity=[Security.Principal.WindowsIdentity]::GetCurrent()
$principal=New-Object Security.Principal.WindowsPrincipal($identity)
if ($principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run non-elevated' }
$base=[Environment]::GetFolderPath('LocalApplicationData')
$app=Join-Path $base 'longbridge-hub-v3'
$data=Join-Path $app 'data'
$bin=Join-Path $app 'longbridge-hub-v3.exe'
$config=Join-Path $app 'hub.env'
$taskName='longbridge-hub-v3'
$arguments='serve-config "'+$config+'"'
$sid=$identity.User.Value
$allowed=@($sid,'S-1-5-18')
function Assert-Private([string]$Path,[bool]$Directory) {
    $item=Get-Item -LiteralPath $Path
    if ($item.PSIsContainer -ne $Directory -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Invalid installed path' }
    $acl=Get-Acl -LiteralPath $Path
    $owner=$acl.GetOwner([Security.Principal.SecurityIdentifier]).Value
    if ($owner -ne $sid) { throw 'Unexpected installation owner' }
    foreach ($rule in $acl.GetAccessRules($true,$true,[Security.Principal.SecurityIdentifier])) {
        if ($rule.AccessControlType -eq 'Allow' -and $allowed -notcontains $rule.IdentityReference.Value) { throw 'Unexpected installation ACL' }
    }
    if ($Path -eq $app -and -not $acl.AreAccessRulesProtected) { throw 'Unprotected installation ACL' }
}
if ((Get-Item -LiteralPath $base).Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Reparse-point base refused' }
Assert-Private $app $true
Assert-Private $data $true
Assert-Private $bin $false
Assert-Private $config $false
$paths=@(Get-Content -LiteralPath $config -Encoding UTF8 | Where-Object { $_ -clike 'LB_HUB_DATA=*' })
if ($paths.Count -ne 1 -or $paths[0] -cne ('LB_HUB_DATA='+$data)) { throw 'Installed data path override refused' }

function Get-V3Task {
    $list=@(Get-ScheduledTask -ErrorAction Stop | Where-Object {$_.TaskName -eq $taskName -and $_.TaskPath -eq '\'})
    if ($list.Count -gt 1) { throw 'Ambiguous V3 task' }
    if ($list.Count -eq 1) { return $list[0] }
}
function Resolve-Sid([string]$Name) {
    if ($Name -match '^S-1-') { return $Name }
    return (New-Object Security.Principal.NTAccount($Name)).Translate([Security.Principal.SecurityIdentifier]).Value
}
function Assert-Task($Task) {
    if (-not $Task -or @($Task.Actions).Count -ne 1 -or $Task.Actions[0].Execute -ne $bin -or
        $Task.Actions[0].Arguments -cne $arguments -or $Task.Actions[0].WorkingDirectory -ne $app -or
        (Resolve-Sid $Task.Principal.UserId) -ne $sid -or
        $Task.Principal.LogonType.ToString() -ne 'Interactive' -or $Task.Principal.RunLevel.ToString() -ne 'Limited') { throw 'Unexpected V3 task definition' }
    $triggers=@($Task.Triggers | Where-Object {$_})
    if ($triggers.Count -gt 1) { throw 'Unexpected V3 task triggers' }
    foreach ($trigger in $triggers) {
        if ($trigger.CimClass.CimClassName -ne 'MSFT_TaskLogonTrigger' -or (Resolve-Sid $trigger.UserId) -ne $sid) { throw 'Unexpected V3 trigger' }
    }
}
function Assert-NoV2([bool]$ForLogin=$false) {
    foreach ($v2 in @(Get-ScheduledTask -ErrorAction Stop | Where-Object {$_.TaskName -eq 'LongbridgeHub'})) {
        if ($v2.State -in @('Running','Queued') -or ($ForLogin -and $v2.State -ne 'Disabled')) { throw 'Stop default V2 task (disable its login startup before enabling V3) and all other account owners' }
    }
}
function Invoke-Check([string]$Command) {
    & $bin $Command --env-file $config
    if ($LASTEXITCODE -ne 0) { throw "V3 $Command failed" }
}
function Test-Ready([bool]$RequireAuth=$false) {
    $result=& $bin status --env-file $config
    $code=$LASTEXITCODE
    if ($code -notin @(0,2)) { return $false }
    try { $v=$result | ConvertFrom-Json } catch { return $false }
    if ($v.process_liveness -ne $true -or ($v.authenticated_status -ne 'ok' -and ($RequireAuth -or $v.authenticated_status -ne 'auth_required'))) { return $false }
    Write-Host ($result -join '')
    return $true
}
function Stop-V3 {
    $t=Get-V3Task
    Assert-Task $t
    if ($t.State -in @('Running','Queued')) { Stop-ScheduledTask -TaskName $taskName -TaskPath '\' }
    $deadline=[DateTime]::UtcNow.AddSeconds(20)
    do {
        $t=Get-V3Task
        Assert-Task $t
        if ($t.State -in @('Ready','Disabled')) {
            & $bin quiescent --env-file $config 2>$null
            if ($LASTEXITCODE -eq 0) { return }
        }
        Start-Sleep -Milliseconds 500
    } while ([DateTime]::UtcNow -lt $deadline)
    throw 'Cannot confirm V3 stopped owner'
}
function Start-V3([bool]$RequireAuth=$false) {
    Assert-NoV2
    $t=Get-V3Task
    Assert-Task $t
    if ($t.State -eq 'Running' -and (Test-Ready $RequireAuth)) { return }
    if ($t.State -in @('Running','Queued')) { Stop-V3 }
    Invoke-Check 'quiescent'
    Invoke-Check 'doctor'
    try {
        Start-ScheduledTask -TaskName $taskName -TaskPath '\'
        $deadline=[DateTime]::UtcNow.AddSeconds(25)
        do {
            $t=Get-V3Task
            Assert-Task $t
            if ($t.State -eq 'Running' -and (Test-Ready $RequireAuth)) { return }
            Start-Sleep -Milliseconds 500
        } while ([DateTime]::UtcNow -lt $deadline)
        throw 'Authenticated readiness failed'
    } catch { Stop-V3; throw }
}
function Register-V3([bool]$Login,[bool]$Replace) {
    $action=New-ScheduledTaskAction -Execute $bin -Argument $arguments -WorkingDirectory $app
    $p=New-ScheduledTaskPrincipal -UserId $identity.Name -LogonType Interactive -RunLevel Limited
    $settings=New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero)
    $params=@{Action=$action;Principal=$p;Settings=$settings;Description='Longbridge Hub V3 managed interactive-user task'}
    if ($Login) { $params.Trigger=New-ScheduledTaskTrigger -AtLogOn -User $identity.Name }
    $definition=New-ScheduledTask @params
    Register-ScheduledTask -TaskName $taskName -TaskPath '\' -InputObject $definition -Force:$Replace | Out-Null
    Assert-Task (Get-V3Task)
}

function Invoke-V3Operation([string]$Operation) {
    if ($Operation -eq 'register') {
        if (Get-V3Task) { throw 'Existing V3 task refused' }
        Assert-NoV2
        Invoke-Check 'quiescent'; Invoke-Check 'doctor'
        Register-V3 $false $false
    } else {
        Assert-Task (Get-V3Task)
        switch ($Operation) {
            'start' { Start-V3 }
            'stop' { Stop-V3 }
            'restart' { Assert-NoV2;Stop-V3;Start-V3 }
            'auth' { Assert-NoV2;Stop-V3;Invoke-Check 'doctor';Invoke-Check 'auth';Start-V3 $true; & $bin permissions --env-file $config; if ($LASTEXITCODE -ne 0) { Write-Warning 'V3 authorized; cached permission profile unavailable' } }
            'status' { & $bin status --env-file $config; exit $LASTEXITCODE }
            {$_ -in @('enable','disable')} {
                $login=$Operation -eq 'enable'
                if ($login) { Assert-NoV2 $true }
                $wasRunning=(Get-V3Task).State -eq 'Running'
                Stop-V3
                Register-V3 $login $true
                if ($wasRunning) { Start-V3 }
                Write-Host 'Updated login trigger; prior running state restored'
            }
            'uninstall' { Stop-V3;Unregister-ScheduledTask -TaskName $taskName -TaskPath '\' -Confirm:$false; if (Get-V3Task) { throw 'Task still registered' }; Write-Host 'V3 task retired; config, data, binary and credentials retained' }
        }
    }
}

$mutex=New-Object Threading.Mutex($false,('Local\OnePiecsLongbridgeHubV3-'+$sid))
$held=$false
try {
    try {$held=$mutex.WaitOne(0)} catch [Threading.AbandonedMutexException] {$held=$true}
    if (-not $held) { throw 'Another V3 service operation is active' }
    Invoke-V3Operation $Operation
} finally { if ($held) { $mutex.ReleaseMutex() };$mutex.Dispose() }
