# V3 macOS arm64 managed deployment (development candidate)

Run from the unified V3 checkout, non-root GUI user. Python 3, openssl and
plutil are required; Go only for an explicit source build. Source builds
use the same verified SDK extension as the normal V3 prebuilt candidates.

```sh
bash deploy/v3/macos/deploy.sh --version v3 --binary FILE --sha256 TRUSTED_DIGEST --enable
# Alternatively: --version v3 --from-source
bash deploy/v3/macos/deploy.sh --auth
bash deploy/v3/macos/deploy.sh --status
bash deploy/v3/macos/deploy.sh --restart
bash deploy/v3/macos/deploy.sh --stop
bash deploy/v3/macos/deploy.sh --start
bash deploy/v3/macos/deploy.sh --disable
bash deploy/v3/macos/deploy.sh --uninstall
```

Default install starts; --offline installs only. --enable sets RunAtLoad
for future GUI logins (not boot); --disable clears it, without stopping the
current instance. The low-level install.sh remains file-only. Only trusted
digest-selected candidates declaring market V6 and factor V1 are accepted.
The wrapper refuses custom plist definitions, uses a private operation lock,
and requires the default V2 agent unloaded before start/auth/restart.
Before enabling login startup, the default V2 login plist must also be
retired by the operator. Other labels and remote/manual owners must be
stopped by the operator. Direct launchctl and future login bypass the
wrapper; do not enable another same-account owner alongside V3.
The service is local loopback, auth_required is accepted on normal start;
auth explicitly registers a dedicated client if missing and requires ok
after restart. Failure leaves the service stopped when stop can be confirmed.
Status exit 0=ok, 2=degraded, 1=invalid/unavailable; never certifies market
readiness. Stop confirms the owner lock and port are free. Uninstall retires
only the plist, retaining all data, credentials and config. Keep logs private.
No automatic restart policy, same-schema upgrade or backup on macOS yet.
Native launchd/ACL/shutdown and actual OAuth acceptance remain release gates;
Linux mock tests and cross-build are not native validation.

See [V3 network options](../NETWORK.md) for explicit upstream proxy and TLS-only LAN read access.

The default deployment binary now includes the full quote Profile extension.
`longbridge-hub-v3 version` reports `profile_extension` and
`profile_patch_sha256` without contacting the provider. See the
[verified SDK build documentation](../sdk-profile-candidate/README.md).
