# Managed same-schema upgrade and recovery

```sh
bash deploy/linux/deploy.sh --upgrade --binary FILE --sha256 TRUSTED_DIGEST --permit-backup
bash deploy/linux/deploy.sh --rollback --sha256 TRUSTED_PREVIOUS_DIGEST --permit-backup
bash deploy/linux/deploy.sh --recover-upgrade
```

Only trusted, operator-selected V6 artifacts are supported. Candidate verification
and staging precede service stop. An active healthy service is restarted and
checked at its prior authentication level; an inactive/failed unit stays stopped.
Backup permission is mandatory if market.db exists. The previous binary and
backup are retained. A failed activation attempts binary rollback only if the
quiescent market bytes still match the pre-switch snapshot; any changed or new
database, sidecars, or changed factor registry blocks automatic rollback. No database
is overwritten or restored in place. A durable private upgrade.pending journal
blocks subsequent managed operations except stop and explicit recovery; recovery
returns to the previous binary/state, not the interrupted target. The installed pre-start guard blocks systemd startup while an upgrade is
pending, including after reboot. A managed activation uses a short-lived permit
bound to the boot ID, live lock-holder PID/start time and journal digest. Exact
older installer-owned guards are atomically updated on managed switch/recovery;
custom guards are refused. A stale permit cannot authorize startup. Direct
binary execution and internal offline scripts still bypass the wrapper; do not
invoke them concurrently. Inspect the journal and stop the unit before operator
intervention. This is not full power-loss recovery certification. No release discovery/download, signature verification,
cross-schema switch. Managed paired switches require explicit Market V6 and Factor V1 declarations from both binaries, a verified paired backup outside the data tree, and exact hashes of both databases before rollback. Old binaries without the factor declaration cannot switch a populated pair. --offline retains the previous market-only stopped-only
mode. Service liveness is not proof of market readiness.

---

# Unified service management

The unified installer now starts the V3 user service after a successful install.
Use `--offline` for the previous file-only behavior. Add `--enable` to
start and enable the user unit at user-manager startup (not system-wide boot;
no linger changes or sudo). A missing client ID is a healthy degraded
`auth_required` state, not a failed installation.

```sh
./deploy/linux/deploy.sh --version v3 --binary /path/to/candidate --sha256 TRUSTED_DIGEST --enable
# First auth registers and saves a V3 client if the ID is blank:
./deploy/linux/deploy.sh --auth
./deploy/linux/deploy.sh --status
./deploy/linux/deploy.sh --restart
./deploy/linux/deploy.sh --disable
./deploy/linux/deploy.sh --uninstall
```

The auth workflow stops the V3 unit, validates
the offline configuration, performs explicit OAuth, and starts the unit only
on success, requiring authenticated status ok after restart. Failed authorization leaves it stopped. No browser authorization
during service start. Starting requires the standard unmodified local user unit,
no effective drop-ins, and a stopped V2 user unit. Manual/remote account
owners must still be stopped by the operator. New installations use explicit managed configuration and bounded restart on failure
(three starts per 120 seconds, five-second restart delay). Exact legacy units
remain supported without silently rewriting them. auth_required does not exit
and is not a restart trigger. No service management command
changes V2, system-wide services, or user linger. Auth uses the explicit standard
env-file; the V3 binary fills its historical fixed data directory only for
that exact file. Start checks authenticated liveness (ok or auth_required);
provider permissions and market readiness are not verified. Failed startup
requests stop and checks inactive/failed state. A manager failure may leave
installed files or an uncertain service state; no data deletion. Uninstall
stops/disables and retires the V3 unit, preserving data, config, binary.
For previously stopped offline maintenance, `--uninstall --offline` preserves
the old behavior. Managed upgrade/rollback now preserve the prior service state. Low-level install.sh remains file-only.

---

# Independent authorization and degraded startup

The V3 binary accepts `auth` as a separate interactive command. Fill the
registered client ID in the private installed hub.env only if using a pre-existing dedicated client. Otherwise the explicit auth command registers one and saves it before browser authorization. Stop all account
owners, including the V3 service (the command holds the V3 owner lock and
reserves its loopback port), then run as the service user:

```sh
systemctl --user stop longbridge-hub-v3.service
"$HOME/.local/lib/longbridge-hub-v3/longbridge-hub-v3" auth
systemctl --user start longbridge-hub-v3.service
```

The auth command reads LB_CLIENT_ID/LB_HUB_DATA from the environment for a
manual instance; otherwise it reads the standard private installed config
as data, not shell. It verifies that the SDK's cache exists and is unexpired,
not provider entitlements. Explicit managed auth registers a public PKCE production client only when the ID is missing. The client ID is saved before browser authorization so a failed/canceled browser flow can reuse it. No response body or registration access token is logged or stored. Registration uses the documented production endpoint, respects standard HTTP proxy environment settings for registration only, does not retry ambiguous failures, and requires a trusted private config directory without concurrent edits. No registration during serve, doctor or installation. Manual environment-only auth still requires an existing client ID. Cross-platform managed configuration can use `auth --env-file ABS_PATH`, `serve --env-file ABS_PATH` and `doctor --env-file ABS_PATH` (absolute LB_HUB_DATA required in those files). The explicit file never inherits a different client ID or data directory from the environment. The original serve-config / doctor-config commands remain compatible; empty client ID now passes configuration preflight, with doctor reporting client_id_configured=false. SDK cache is
shared by client ID under ~/.longbridge/openapi/tokens; use a dedicated V3
client ID, do not authorize concurrently with V2 or another owner.
The SDK's callback port is 60355. Interactive URL is printed only by auth
(or the explicitly authorized trade probe). Do not share it.

Serve (including the legacy no-argument form) requires a private Hub token
but can start with no client ID or no usable cached OAuth token. It holds
the owner lock and port and serves /health = auth_required, authenticated
/v3/status = auth_required; other authenticated requests return 503.
No market or factor database is opened, no provider quote context is built.
The normal live path loads only a private, unexpired SDK cache; SDK Build
is passed an already-canceled context for that cache-load operation. Expired
cache requires explicit auth again; normal SDK access-token refresh while
running remains unchanged. A cache changing during startup may briefly
cause an SDK callback listener to bind, but cannot emit a browser URL or wait
for interactive authorization. Provider connection failures after cached
authentication are still startup errors in this phase, not a retry service.
The status check reports degraded liveness and exits 2 (not market-ready).
The unified service management entry above supersedes manual startup instructions.

---

# V3 Linux unified entry (development alpha)

Use the new V3-only compatibility entry from the unified checkout:

```sh
bash deploy/linux/deploy.sh --version v3 --binary /path/to/candidate --sha256 TRUSTED_DIGEST
# Or explicitly build from source:
bash deploy/linux/deploy.sh --version v3 --from-source
# Managed same-schema upgrade, with permission to retain a market backup:
bash deploy/linux/deploy.sh --upgrade --binary /path/to/candidate --sha256 TRUSTED_DIGEST --permit-backup
bash deploy/linux/deploy.sh --rollback --sha256 TRUSTED_PREVIOUS_DIGEST --permit-backup
bash deploy/linux/deploy.sh --status
bash deploy/linux/deploy.sh --uninstall
```

Prebuilt path does not require Go on the target. It executes a private copy's offline
version command only after matching a separately trusted digest. Version verifies
V3 live module, Linux architecture, CGO and schema. It is not signature verification.
Candidates must be trusted and built with the new version command. Old builds may
use the original source/Go staging path. Upgrade stages and switches using existing
checks, automatically chooses a private local backup destination when explicitly
permitted. All binary switches occur stopped and exact-schema V6, without sidecars. Managed paired switches also require factor V1; the legacy offline entry remains market-only. See unified service management above; uninstall retires the
unit and preserves data/config/binary. This is not a production release. The older
maintenance scripts below remain supported internal tools.

History guard defaults are 6 requests / 3 new symbols per 30s; overrides are
optional. Retention permission and explicit scope remain required.

---

# V3 Linux first installation (alpha, not a V2 upgrade)

**Do not use the V2 deploy script or replace its executable/service.** This
installer stages the V3 live command from the root module, not hub-demo. It does not start
or enable a service, authorize OAuth, contact the quote provider, or migrate
data. Go dependency downloads may require network access. Run as the intended
unprivileged Linux user, with Go supported by go.mod, Python 3 and
openssl installed. The source installer uses the verified SDK extension
by default. Prebuilt installation does not require the SDK build tools.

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

By default any existing V3 destination, including data directory or dangling
symlink, is rejected. Operators with existing manual V3 data must not delete it
just to run the installer. Explicit data-directory adoption is described below.
Existing installed binaries, units and configuration are still never overwritten.
Custom XDG_CONFIG_HOME is unsupported. Use the standard home layout.
If a filesystem error interrupts installation, inspect the partial V3 paths;
do not blindly delete or rerun. The installer assumes a trusted private home
directory, not concurrent hostile filesystem mutations.

## Adopt an existing manual V3 data directory

Only the fixed ~/.longbridge-hub-v3 path is supported. Stop all owners of the
account and verify that the data belongs to the intended V3 instance and that
retention is permitted. Data directory must be owned by the service user,
mode 0700, non-symlink; market.db must be existing, nonempty, regular, mode
0600, singly linked. The same checks apply to existing WAL/SHM/owner.lock.
Do not blindly change permissions or move databases to satisfy the checks.

```sh
bash deploy/v3/linux/install.sh --adopt-existing-data
```

The installer holds the same Linux flock as the V3 runtime while installing.
It neither opens the SQLite database nor modifies its market/WAL contents,
and does not reuse your old config/token; a missing owner.lock may be created.
It does not validate schema or data provenance. Persistence remains disabled
until you explicitly configure it. Existing app/config/unit paths are rejected.
Verify scope, schema, backup, permissions and account before starting.

## Backup before adoption, migration or upgrade

For an existing local market.db, stop the owner and any other database
writers; confirm backup retention is permitted. Choose a new private local
destination under a trusted directory (never a shared/public directory).

```sh
bash deploy/v3/linux/backup-market.sh --permit-backup "$HOME/v3-market-backup-001"
```

Requires Python 3 with sqlite3 and flock. Holds the same owner lock; uses
SQLite Backup API with a read-only source, including committed WAL content.
Checks recognizable schema shape and user_version 1..6, verifies backup
integrity, records SHA-256, bytes and schema version in MANIFEST.json.
A missing manifest means the backup did not complete successfully; do not
use partial files. This is market.db only, not factors, research archives,
credentials or a coordinated multi-database backup. SQLite may access
or create SHM sidecars; no logical source mutation or schema migration.
Restore is supported only to a new offline directory, from an exact schema V6
backup. Older schema backups are retained but not eligible for this restore
path; no automatic downgrade or upgrade. Run:

```sh
bash deploy/v3/linux/restore-market.sh --permit-restore "$HOME/v3-market-backup-001" "$HOME/v3-restored-001"
```

Checks backup permissions, manifest, byte count, SHA-256, absence of sidecars,
integrity and identity; copies verified data to a new directory and invokes
the existing Go hub-maintain rotation operation. The destination has a new
database identity and RESTORED.json only after successful verification.
The maintenance open may recover abandoned repair claims. Never reuse old
client cursors. No live directory replacement or service activation.
A failed restore may leave an incomplete destination; do not use it.
The backup and original live database are left untouched. Full recovery
drills and automatic binary/data activation remain pending.

## Candidate build and upgrade staging (not activation)

From a clean V3 source checkout on a trusted build machine:

```sh
bash deploy/v3/build-candidates.sh /absolute/new-candidate-directory
```

Builds CGO-disabled Linux amd64/arm64, macOS arm64 and Windows amd64
live-module binaries with V3-only names, BUILD-INFO and SHA256SUMS.
The Linux CI candidate job uploads unsigned, short-lived artifacts; it
does not publish a GitHub Release. Cross compilation is not target-host
acceptance. Verify provenance and obtain the expected SHA-256 through a
trusted channel. Checksums alone are not signatures.

On Linux, stage the matching candidate using its independently verified
digest:

```sh
bash deploy/v3/linux/stage-upgrade.sh --sha256 <trusted-64-hex-digest> /path/to/candidate
```

Requires Go to inspect embedded metadata without executing the candidate.
The script copies and validates the digest, live module path, target
architecture and CGO setting; it keeps a non-executable digest-named
file beside the current binary. It does not replace the running executable,
start/stop services, alter configuration or open a database. Embedded
metadata is not authenticity evidence. Offline activation is limited to binaries which both explicitly report schema
V6 via the new schema-version command. The installed binary and the candidate
must be trusted; the command executes them without provider credentials.
Older builds without this command cannot use this switch path. Cross-schema
migration and rollback remain prohibited.

Stop the service and all other owners explicitly. For a clean installation
without market.db:

```sh
bash deploy/v3/linux/switch-binary.sh --sha256 <trusted-digest>
```

If market.db exists, confirm backup retention rights and supply a fresh
private local backup directory:

```sh
bash deploy/v3/linux/switch-binary.sh --sha256 <trusted-digest> --backup "$HOME/v3-pre-switch-001"
```

Requires the standard installed unit/config, no local drop-ins or data path
overrides, clean offline database without sidecars, schema V6 and valid
identity. Takes a backup and checks the database bytes have not changed
before acquiring the owner lock for the switch. Retains the previous binary
as a digest-named non-executable candidate and atomically renames the new
binary into place. No auto start, no configuration or database migration.
Reusing the previous digest performs a same-schema binary rollback; if the
database exists, use a new backup directory for each switch. This cannot
undo changes to market data or other databases. Exact schema numbers are
necessary, not sufficient, for semantic compatibility; trust the release
and verify actual client/analysis compatibility before activation.
Do not run competing manual/systemd starts during maintenance.

## Offline doctor

The live binary now accepts the exact doctor command and exits before
OAuth or provider initialization. Supply the intended environment through
a trusted environment manager (do not source arbitrary env files):

```sh
"$HOME/.local/lib/longbridge-hub-v3/longbridge-hub-v3" doctor
```

Doctor validates the same persistence configuration as live, requires
a token of at least 16 characters, and reports only non-secret fields.
For persistent mode, a missing database is reported as not_created; an
existing quiescent database is read without migration, with exact schema V6
and identity checks. It rejects existing SQLite sidecars conservatively.
Stop all writers first, or use a verified offline copy. It does not lock
the owner, verify full schema contents or integrity, check OAuth/account
permissions, or certify readiness. Windows ACLs and path handling are
not acceptance-tested. The normal live server now reserves 127.0.0.1:44131
before OAuth, preventing another same-port local live instance from
opening an upstream session. This is not distributed account exclusion.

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
on the target system. Current managed units support bounded restart and explicit user-level enable; the oldest static units do not. Do not weaken the guard to bypass an unexplained failure.
A successful /health is process liveness only. Validate authenticated
/v3/status and a separately authorized limited provider smoke test before
adopting this endpoint in OpenBar. Never print credentials in logs or shell
history. Data quality, permissions and finality remain independent gates.

## Local service check and retirement

```sh
bash deploy/v3/linux/check-service.sh
```

Reads only the local V3 /health and authenticated /v3/status endpoints.
The token is read from the private configuration without shell evaluation
or command-line exposure. Reports process liveness and subscription state
only. A reconcile-required or closed status is nonzero; no provider calls
or data-readiness certification. The check does not start/stop any service.

For service retirement, first explicitly stop V3 and other owners:

```sh
systemctl --user stop longbridge-hub-v3.service
bash deploy/v3/linux/retire-service.sh --keep-data
```

Preserves the unit as longbridge-hub-v3.service.retired, acquires the owner
lock, reloads the user manager, and retains binaries, configuration,
credentials, and all data. Does not touch V2. This is service
decommissioning, not complete package deletion. If daemon reload fails,
reconcile the manager before starting another owner. No automatic reinstall
or reactivation. Manual/remote owners, custom units and other users remain
an operator responsibility.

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

Run also `bash deploy/v3/linux/test-backup.sh` for a SQLite fixture with WAL,
and `bash deploy/v3/linux/test-stage.sh` for checksum and metadata guards.
`bash deploy/v3/linux/test-restore.sh` uses the actual V6 migrations and Go
identity maintenance; requires Go dependencies. Runtime tests cover
doctor and the local port conflict before OAuth.
The installer test uses a private temporary HOME, fake Go build and fake systemctl;
it checks isolation, file permissions, existing-data refusal and the local
guard. It does not certify a real binary, systemd, OAuth or upstream owner.
Real Linux amd64/arm64, macOS and Windows installation/upgrade/recovery
acceptance is still pending. No release promotion or default-feed change.

## Paired offline backup and restore (unified development branch)

Stop all writers, confirm retention rights, and use a trusted private local directory. Both databases must be present with exact market V6 and factor V1 schemas and no SQLite sidecars. This is a deliberately quiescent-only path, not live backup. Never remove sidecars to force admission.

```sh
python3 deploy/v3/linux/paired-backup.py backup --permit-backup "$HOME/v3-paired-001"
python3 deploy/v3/linux/paired-backup.py restore --permit-restore "$HOME/v3-paired-001" "$HOME/v3-restored-001"
```

Both snapshots are taken under one cooperating owner lock. Format 2 records both file sizes, schemas and SHA-256; a successful restore preserves the backed-up factor bytes and rotates the market identity (clients must resync). Only new offline destinations are allowed. Missing completion markers mean failure; leave incomplete destinations for inspection. The caller must trust the backup provenance and keep all other writers stopped. SQLite integrity and schema checks do not validate economic factor authority or every factor record. Credentials, research state, cross-host ownership, active cutover and power-loss recovery are outside this gate. The old market-only backup and offline deployment entry explicitly refuse factor registries; managed same-schema paired switching uses the joint backup and verifies both database hashes.

See [V3 network options](../NETWORK.md) for explicit upstream proxy and TLS-only LAN read access.

### Check market permissions (local owner)

```sh
curl --noproxy '*' -fsS -H "Authorization: Bearer $LB_HUB_TOKEN" \
  'http://127.0.0.1:44131/health?permissions=1' | jq
```

Use the existing private Hub token. This reads the cached startup profile;
no extra provider requests. See [network options](../NETWORK.md#local-market-permission-diagnostics)
for limits and security semantics.

The default deployment binary now includes the full quote Profile extension.
`longbridge-hub-v3 version` reports `profile_extension` and
`profile_patch_sha256` without contacting the provider. See the
[verified SDK build documentation](../sdk-profile-candidate/README.md).
