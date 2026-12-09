# V3 Windows amd64 managed deployment (development candidate)

Use Windows PowerShell 5.1 as a non-elevated interactive user on local NTFS.
The task is not a system service. Source build requires Go and Python 3
(`python` on PATH) and uses the verified SDK extension; trusted prebuilt
installation does not.

```powershell
.\deploy\v3\windows\deploy.ps1 -Version v3 -Binary FILE -Sha256 TRUSTED_DIGEST -Enable
# Or -Version v3 -FromSource
.\deploy\v3\windows\deploy.ps1 -Operation auth
.\deploy\v3\windows\deploy.ps1 -Operation status
.\deploy\v3\windows\deploy.ps1 -Operation restart
.\deploy\v3\windows\deploy.ps1 -Operation stop
.\deploy\v3\windows\deploy.ps1 -Operation start
.\deploy\v3\windows\deploy.ps1 -Operation disable
.\deploy\v3\windows\deploy.ps1 -Operation uninstall
```

Default install registers and starts the V3 task; -Offline installs files
only, and -Operation register can subsequently register the on-demand task.
-Enable adds a current-user logon trigger, not boot startup. Enable/disable
stop and re-register the exact V3 task, restoring a previously running
instance. A failure may leave the task stopped; inspect before retrying.
No V2 task/configuration is changed. Stop default V2 and all other owners
before starting or authorizing V3; disable default V2's login task before
enabling V3 login. Custom V2 tasks and remote owners are operator checks.
The wrapper validates its task action/principal/trigger and private install
ACL. Status uses authenticated loopback, not provider readiness; normal
start accepts auth_required, auth restart requires ok. Stop-ScheduledTask
may terminate abruptly; owner/port release is checked, but persistence
integrity and graceful native Windows shutdown are not yet certified.
Uninstall removes only the validated V3 task. Config, data, binary and
credentials are retained. No automatic upgrade, backup or data adoption.
The existing low-level install.ps1 and register-task.ps1 remain available.
Native scheduler/ACL/shutdown and real OAuth remain release gates.

See [V3 network options](../NETWORK.md) for explicit upstream proxy and TLS-only LAN read access.

The default deployment binary now includes the full quote Profile extension.
`longbridge-hub-v3 version` reports `profile_extension` and
`profile_patch_sha256` without contacting the provider. See the
[verified SDK build documentation](../sdk-profile-candidate/README.md).
