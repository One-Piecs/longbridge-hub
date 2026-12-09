# V3 unified Windows entry. Source build is explicit.
[CmdletBinding(DefaultParameterSetName='Operation')]
param(
    [Parameter(Mandatory=$true,ParameterSetName='Install')][ValidateSet('v3')][string]$Version,
    [Parameter(ParameterSetName='Install')][string]$Binary,
    [Parameter(ParameterSetName='Install')][string]$Sha256,
    [Parameter(ParameterSetName='Install')][switch]$FromSource,
    [Parameter(ParameterSetName='Install')][switch]$Offline,
    [Parameter(ParameterSetName='Install')][switch]$Enable,
    [Parameter(Mandatory=$true,ParameterSetName='Operation')][ValidateSet('register','start','stop','restart','auth','status','enable','disable','uninstall')][string]$Operation
)
$ErrorActionPreference='Stop'
$manager=Join-Path $PSScriptRoot 'manage-service.ps1'
if ($PSCmdlet.ParameterSetName -eq 'Install') {
    if ($Offline -and $Enable) { throw 'Offline and Enable conflict' }
    if ($FromSource -and ($Binary -or $Sha256)) { throw 'Choose source or binary' }
    if (-not $FromSource -and (-not $Binary -or -not $Sha256)) { throw 'Specify Binary and Sha256 or FromSource' }
    & (Join-Path $PSScriptRoot 'install.ps1') -Binary $Binary -Sha256 $Sha256
    if (-not $Offline) {
        & $manager -Operation register
        if ($Enable) { & $manager -Operation enable }
        & $manager -Operation start
    }
} else {
    & $manager -Operation $Operation
    if ($Operation -eq 'status') { exit $LASTEXITCODE }
}
