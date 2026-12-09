# Offline mocked Windows task orchestration. No native task, provider or ACL calls.
$ErrorActionPreference='Stop'
$tokens=$null;$errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile((Join-Path $PSScriptRoot 'manage-service.ps1'),[ref]$tokens,[ref]$errors)
if ($errors.Count) { throw ($errors | Out-String) }
# Load only function definitions from the production script; do not execute
# its Windows platform, ACL or operation mutex entrypoint on Linux.
foreach ($fn in $ast.FindAll({param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst]},$false)) {
    . ([scriptblock]::Create($fn.Extent.Text))
}
$bin='Invoke-MockBin'
$app='fixture-app';$config='fixture-config';$sid='S-1-5-21-123'
$arguments='serve-config "fixture-config"';$taskName='longbridge-hub-v3'
$identity=[pscustomobject]@{Name=$sid}
$script:task=$null;$script:v2=$null;$script:authorized=$false;$script:failAuth=$false
function Assert($Condition,[string]$Message) { if (-not $Condition) { throw $Message } }
function Deny([scriptblock]$Body) {
    $failed=$false;try { & $Body } catch { $failed=$true }
    Assert $failed 'Unexpected successful operation'
}
function Get-ScheduledTask {
    param($ErrorAction)
    if ($script:task) { $script:task }
    if ($script:v2) { $script:v2 }
}
function New-ScheduledTaskAction {
    param($Execute,$Argument,$WorkingDirectory)
    [pscustomobject]@{Execute=$Execute;Arguments=$Argument;WorkingDirectory=$WorkingDirectory}
}
function New-ScheduledTaskPrincipal {
    param($UserId,$LogonType,$RunLevel)
    [pscustomobject]@{UserId=$UserId;LogonType=$LogonType;RunLevel=$RunLevel}
}
function New-ScheduledTaskSettingsSet {
    param($MultipleInstances,$ExecutionTimeLimit)
    [pscustomobject]@{MultipleInstances=$MultipleInstances;ExecutionTimeLimit=$ExecutionTimeLimit}
}
function New-ScheduledTaskTrigger {
    param([switch]$AtLogOn,$User)
    [pscustomobject]@{UserId=$User;CimClass=[pscustomobject]@{CimClassName='MSFT_TaskLogonTrigger'}}
}
function New-ScheduledTask {
    param($Action,$Principal,$Settings,$Description,$Trigger)
    [pscustomobject]@{Actions=@($Action);Principal=$Principal;Settings=$Settings;Triggers=@($Trigger | Where-Object {$_});TaskName=$taskName;TaskPath='\';State='Ready'}
}
function Register-ScheduledTask {
    param($TaskName,$TaskPath,$InputObject,[switch]$Force)
    if ($script:task -and -not $Force) { throw 'Existing task' }
    $script:task=$InputObject
}
function Start-ScheduledTask {
    param($TaskName,$TaskPath)
    $script:task.State='Running'
}
function Stop-ScheduledTask {
    param($TaskName,$TaskPath)
    $script:task.State='Ready'
}
function Unregister-ScheduledTask {
    param($TaskName,$TaskPath,[switch]$Confirm)
    $script:task=$null
}
function Invoke-MockBin {
    $global:LASTEXITCODE=0
    switch ($args[0]) {
        'quiescent' { if ($script:task -and $script:task.State -eq 'Running') { $global:LASTEXITCODE=1 } }
        'doctor' {}
        'permissions' {}
        'auth' {
            if ($script:failAuth) { $global:LASTEXITCODE=1 }
            else { $script:authorized=$true }
        }
        'status' {
            if ($script:task.State -ne 'Running') { $global:LASTEXITCODE=1 }
            else {
                $state='ok'
                if (-not $script:authorized) {$state='auth_required';$global:LASTEXITCODE=2}
                @{process_liveness=$true;authenticated_status=$state}|ConvertTo-Json -Compress
            }
        }
        default { throw 'Unexpected candidate call' }
    }
}
Invoke-V3Operation register
Assert ($script:task.State -eq 'Ready') 'Task not registered'
$script:v2=[pscustomobject]@{TaskName='LongbridgeHub';TaskPath='\';State='Running'}
Deny {Invoke-V3Operation start}
$script:v2.State='Ready'
Deny {Invoke-V3Operation enable}
$script:v2.State='Disabled'
Invoke-V3Operation start
Assert ($script:task.State -eq 'Running') 'Degraded start failed'
Invoke-V3Operation enable
Assert ($script:task.State -eq 'Running' -and @($script:task.Triggers).Count -eq 1) 'Enable did not preserve running state'
$script:failAuth=$true
Deny {Invoke-V3Operation auth}
Assert ($script:task.State -eq 'Ready') 'Failed auth did not leave stopped'
$script:failAuth=$false
Invoke-V3Operation auth
Assert ($script:task.State -eq 'Running' -and $script:authorized) 'Auth did not restart'
Invoke-V3Operation restart
Invoke-V3Operation disable
Assert ($script:task.State -eq 'Running' -and @($script:task.Triggers).Count -eq 0) 'Disable did not preserve running state'
$script:task.Actions[0].Arguments='custom'
Deny {Invoke-V3Operation uninstall}
Assert ($script:task.State -eq 'Running') 'Custom task touched'
$script:task.Actions[0].Arguments=$arguments
Invoke-V3Operation uninstall
Assert (-not $script:task) 'Task not retired'
Assert ($script:v2.State -eq 'Disabled') 'V2 modified'
Write-Host 'Windows task lifecycle mock PASS'
