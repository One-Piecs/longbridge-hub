# V3 Linux first installation (alpha, not a V2 upgrade)

**Do not use the V2 deploy script or replace its executable/service.** This
installer stages the V3 live module from source, not hub-demo. It does not start
or enable a service, authorize OAuth, contact the quote provider, or migrate
data. Go dependency downloads may require network access. Run as the intended
unprivileged Linux user, with Go supported by live/go.mod and openssl installed.

| Resource | V3 |
|---|---|
| Binary | ~/.local/lib/longbridge-hub-v3/longbridge-hub-v3 |
| Config | ~/.config/longbridge-hub-v3/hub.env (0600) |
| Data | ~/.longbridge-hub-v3/ (0700) |
| User service | longbridge-hub-v3.service |
| HTTP | 127.0.0.1:44131 (fixed by current live implementation) |

Run from the V3 checkout:

```sh
bash deploy/v3/linux/install.sh
```

First-install only: any existing V3 destination, including data directory or
dangling symlink, is rejected. This is intentional. Operators with existing
manual V3 data must not delete it just to run the installer. Explicit adoption,
migration, upgrades, backup and rollback automation are separate work.
Custom XDG_CONFIG_HOME is unsupported. Use the standard home layout.
If a filesystem error interrupts installation, inspect the partial V3 paths;
do not blindly delete or rerun. The installer assumes a trusted private home
directory, not concurrent hostile filesystem mutations.

## Before starting

1. Check every host and user for other live owners of this Longbridge account.
   Stop them explicitly, including manually launched processes. Do not run
   V2 and V3 concurrently against the same account. The startup guard only
   checks the default local V2 user systemd unit; it is not a distributed
   account lock and cannot prevent a V2 launch after the check.
2. Edit the V3 hub.env as the service user. Supply the registered OAuth
   LB_CLIENT_ID, retain the generated private LB_HUB_TOKEN, and do not
   override LB_HUB_DATA. Do not copy V2's token or arbitrary V2 variables.
   OAuth SDK cache location/credential behavior is not isolated by this
   installer; verify the account and client ID. Initial interactive OAuth
   must be completed using the SDK-supported flow as the intended user.
3. Persistence is disabled initially. Only after confirming the actual data
   license permits retention, set LB_HUB_PERSIST=1 and
   LB_HUB_PERSIST_ALLOWED=1. Set the documented scope and explicit local
   history budgets from the V3 README/API specification. Do not treat local
   budgets as official provider quotas.
4. Check that port 44131 is unused and that the systemd user manager is
   reachable. V3 should not be exposed via a public reverse proxy.

```sh
systemctl --user daemon-reload
# Explicit operator-controlled cutover (if V2 is running under its default unit):
systemctl --user stop longbridge-hub.service
systemctl --user start longbridge-hub-v3.service
journalctl --user -u longbridge-hub-v3.service -n 50 --no-pager
curl --fail --max-time 3 http://127.0.0.1:44131/health
```

The default V2 unit must be inactive or failed; if systemctl cannot report
its state the guard refuses startup. Missing-unit behavior must be verified
on the target system. There is no automatic restart or enable (no Install
section). Do not weaken the guard to bypass an unexplained failure.
A successful /health is process liveness only. Validate authenticated
/v3/status and a separately authorized limited provider smoke test before
adopting this endpoint in OpenBar. Never print credentials in logs or shell
history. Data quality, permissions and finality remain independent gates.

## Operator rollback to the existing V2 service

Stop V3, verify it and any manual V3 processes have exited and no longer
own the account connection. Then restore the prior V2 service if that was
the previous owner. Restore the client endpoint explicitly; do not mix
datasets or assume that V3 databases are readable by V2.

```sh
systemctl --user stop longbridge-hub-v3.service
systemctl --user is-active longbridge-hub-v3.service
# Expected: inactive (nonzero exit). Check manually before proceeding.
systemctl --user start longbridge-hub.service
```

No database removal, schema downgrade, OAuth cache deletion or V2
configuration modification. Keep V3 data private and retained only as
permitted. This is an owner/service rollback, not a tested database rollback.

## Offline installer test

```sh
bash -n deploy/v3/linux/install.sh
bash -n deploy/v3/linux/test-install.sh
bash deploy/v3/linux/test-install.sh
```

The test uses a private temporary HOME, fake Go build and fake systemctl;
it checks isolation, file permissions, existing-data refusal and the local
guard. It does not certify a real binary, systemd, OAuth or upstream owner.
Real Linux amd64/arm64, macOS and Windows installation/upgrade/recovery
acceptance is still pending. No release promotion or default-feed change.
