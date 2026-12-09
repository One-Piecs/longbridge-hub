# Trusted digest, private new destination only.
[CmdletBinding()]
param([Parameter(Mandatory=$true)][string]$Binary,
      [Parameter(Mandatory=$true)][string]$Sha256,
      [Parameter(Mandatory=$true)][string]$Destination)
$ErrorActionPreference='Stop'
if ($Sha256 -cnotmatch '^[0-9a-f]{64}$') { throw 'Trusted lowercase digest required' }
$source=Get-Item -LiteralPath $Binary
if ($source.PSIsContainer -or $source.Length -le 0 -or ($source.Attributes -band [IO.FileAttributes]::ReparsePoint) -or (Test-Path -LiteralPath $Destination)) { throw 'Invalid candidate or destination' }
[IO.File]::Copy($source.FullName,$Destination,$false)
if ((Get-FileHash -LiteralPath $Destination -Algorithm SHA256).Hash.ToLowerInvariant() -cne $Sha256) { throw 'Candidate digest mismatch' }
$psi=New-Object Diagnostics.ProcessStartInfo
$psi.FileName=$Destination
$psi.Arguments='version'
$psi.UseShellExecute=$false
$psi.RedirectStandardOutput=$true
$psi.RedirectStandardError=$true
$psi.CreateNoWindow=$true
$psi.EnvironmentVariables.Clear()
$psi.EnvironmentVariables['SystemRoot']=$env:SystemRoot
$process=[Diagnostics.Process]::Start($psi)
try {
    $out=$process.StandardOutput.ReadToEndAsync()
    $err=$process.StandardError.ReadToEndAsync()
    if (-not $process.WaitForExit(5000)) { $process.Kill(); throw 'Candidate version timed out' }
    if ($process.ExitCode -ne 0 -or $out.Result.Length -gt 16384) { throw 'Invalid candidate version' }
    $v=$out.Result | ConvertFrom-Json
    if ($v.module -cne 'github.com/One-Piecs/longbridge-hub/v3/live' -or $v.goos -cne 'windows' -or $v.goarch -cne 'amd64' -or $v.cgo -cne '0' -or $v.schema -ne 6 -or $v.factor_schema -ne 1) { throw 'Candidate identity mismatch' }
} finally { $process.Dispose() }
if ((Get-FileHash -LiteralPath $Destination -Algorithm SHA256).Hash.ToLowerInvariant() -cne $Sha256) { throw 'Candidate changed during verification' }
