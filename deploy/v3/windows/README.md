# Windows amd64 V3 independent alpha deployment

Requires Windows PowerShell 5.1, non-elevated amd64 session, Go supported by
live/go.mod, local NTFS user profile and Task Scheduler. This is not a
Windows service running as SYSTEM. No V2 files, tasks or data are migrated.

```powershell
.\deploy\v3\windows\install.ps1
```

App/config/data are under LocalAppData\longbridge-hub-v3; config hub.env
is private via an explicit directory DACL for the current user and SYSTEM.
Existing app paths are refused. Task name longbridge-hub-v3, root task path,
on-demand only, interactive logged-in user, no automatic trigger.
Installation does not register the task, start OAuth or call the provider.
Inspect partial installations; do not delete existing databases to retry.

Optionally set a dedicated registered LB_CLIENT_ID in hub.env; explicit auth registers one if blank. Preserve the generated token.
The managed file accepts literal KEY=value, not PowerShell expressions,
quotes, shell expansion or extra variables. Use UTF-8 without BOM. Confirm
actual data retention rights before enabling persistence and setting local
history budgets/scope. Keep the fixed installed data path. Verify NTFS ACLs
on all files; Windows native ACL and reparse-point acceptance remain pending.

Stop all other same-account owners including V2 tasks, manual processes and
remote machines. Initial OAuth may need a foreground run; exit it fully
before starting the task. Verify the SDK credential cache belongs to the
intended user and client ID.

```powershell
$app = Join-Path $env:LOCALAPPDATA 'longbridge-hub-v3'
$bin = Join-Path $app 'longbridge-hub-v3.exe'
$config = Join-Path $app 'hub.env'
& $bin doctor-config $config
# If required, independent OAuth before task start:
& $bin auth --env-file $config
.\deploy\v3\windows\register-task.ps1
Start-ScheduledTask -TaskName 'longbridge-hub-v3' -TaskPath '\'
Invoke-RestMethod 'http://127.0.0.1:44131/health'
```

Registration refuses an existing task and runs offline doctor. It does not
start or enable a logon trigger. Health is liveness only; separately check
authenticated capabilities/status. Do not expose credentials in commands
or logs. Windows task stop may be abrupt: prefer graceful foreground
shutdown where possible, and verify persistence recovery before reuse.

```powershell
Stop-ScheduledTask -TaskName 'longbridge-hub-v3' -TaskPath '\'
Get-ScheduledTask -TaskName 'longbridge-hub-v3' -TaskPath '\'
# After verifying process exit and account release, if retiring:
Unregister-ScheduledTask -TaskName 'longbridge-hub-v3' -TaskPath '\' -Confirm
```

Retain configuration, credentials and all data. Do not restart V2 until
the V3 owner is gone. No Windows automatic upgrade, backup/restore or
data adoption. Native task registration, shutdown, ACLs, OAuth and
recovery remain unverified; cross compilation is not runtime acceptance.
