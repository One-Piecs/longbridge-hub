# macOS arm64 V3 independent alpha deployment

First install only; no V2 upgrade, no auto start, no existing-data adoption.
Requires non-root macOS arm64, Go matching live/go.mod, Python 3, openssl and
plutil. Run from this V3 branch:

```sh
bash deploy/v3/macos/install.sh
```

App/config/logs: ~/Library/Application Support/longbridge-hub-v3.
Data: ~/.longbridge-hub-v3. Agent: ~/Library/LaunchAgents/com.one-piecs.longbridge-hub-v3.plist.
Loopback only 127.0.0.1:44131. Agent RunAtLoad and KeepAlive are false.
The installer builds live, generates a private random token, leaves OAuth
client ID blank and persistence disabled, and does not load the agent.
Existing destination paths are refused. Inspect any partial installation;
do not delete an existing database to retry.

Optionally set a dedicated registered LB_CLIENT_ID in the private hub.env; explicit auth registers one if blank. No shell quoting or
expansion. Retain the generated token. For persistence, explicitly confirm
data retention rights and specify documented scope and local quota fields.
Do not change the installed data path. Verify OAuth SDK cache ownership;
this installer does not isolate SDK cache internals. Stop all same-account
owners across machines/users, including any V2 LaunchAgent or manual
process. A local port guard is not an account-wide lock.

```sh
app="$HOME/Library/Application Support/longbridge-hub-v3"
"$app/longbridge-hub-v3" doctor-config "$app/hub.env"
# Initial OAuth, if needed: run independent auth before loading agent.
"$app/longbridge-hub-v3" auth --env-file "$app/hub.env"
# After the foreground process has completely exited:
launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/com.one-piecs.longbridge-hub-v3.plist"
launchctl kickstart "gui/$(id -u)/com.one-piecs.longbridge-hub-v3"
curl --fail --max-time 3 http://127.0.0.1:44131/health
```

The health response only proves liveness. Check authenticated capabilities and
status separately; no automatic fallback. Log files may contain OAuth URLs;
keep private and avoid sharing them. Stop/retire using explicit bootout:

```sh
launchctl bootout "gui/$(id -u)/com.one-piecs.longbridge-hub-v3"
```

Verify actual process exit and account release before restarting V2.
Do not delete the V3 config, data, or credentials; the plist remains on disk
and should be moved to a private archive if retiring permanently, after
bootout. No automatic upgrade, rollback or backup on macOS yet. Linux
flock/systemd maintenance scripts are not portable. Native launchd, ACL,
OAuth and shutdown verification are pending; syntax and cross-build are
not a native installation test.
