# Operations

Start with the [quick start](../README.md#quick-start) and verify fresh observations
before testing containment.

## Give the guard read access to event logs

Use a dedicated host directory for event logs. Give the n8n container's user
write access to that directory and bind-mount it into the container. On n8n
versions that support `N8N_EVENTBUS_LOGWRITER_LOGFULLPATH`, add these entries
to the existing Compose service and keep its other volumes and settings.

```yaml
services:
  n8n:
    environment:
      N8N_EVENTBUS_LOGWRITER_LOGFULLPATH: /var/log/n8n-events/n8nEventLog.log
    volumes:
      - /srv/n8n-event-logs:/var/log/n8n-events
```

For queue mode, give each process a unique `.log` filename and add each host
path to `files.sources`. If event logs are already on a bind mount, point the
guard at those paths and restrict its permissions to the log files and the
directories needed to read them. The host reader rejects symlinks at event-file
paths. Restrict write access to n8n and filesystem administrators because
these files drive automated unpublishing.

On hosts with POSIX ACL support, these commands grant the service account access
to the directory, new log files, and the existing active file. Run them after
creating the account below and adjust the paths to match your deployment.

```sh
sudo setfacl -m u:n8n-guard:rx,d:u:n8n-guard:rx /srv/n8n-event-logs
sudo setfacl -m u:n8n-guard:r /srv/n8n-event-logs/n8nEventLog.log
sudo -u n8n-guard test -r /srv/n8n-event-logs/n8nEventLog.log
```

Verify permissions on existing archives and after the first rotation. A default
ACL can only grant the permissions allowed by the file mode the writer uses.
[n8n event log paths](https://docs.n8n.io/administer/observe-and-log/stream-logs-to-external-systems/#per-process-event-log-files)

Existing `docker.sources` configurations remain usable when running the guard
directly. That input uses `docker exec` and needs access to the Docker daemon,
which can grant root-level privileges. Configure one input at a time. For the
systemd unit below, migrate to `files.sources` and remove any previous Docker
group membership from the service account. The first run with the host reader
starts at the end of each configured file using new cursors. [Docker privileges](https://docs.docker.com/engine/install/linux-postinstall/)

## Verify enforcement on a test workflow

Set thresholds for the deployment and choose a disposable published workflow.
Keep `jira.enabled` set to `false` if you only want to test containment. Provide
an n8n API key for an account with access to every in-scope workflow. For a
scoped key, select `workflow:list` for the API check, `workflow:read` to verify
publication state, and `workflow:activate` to unpublish. [n8n API key scopes](https://docs.n8n.io/api/authentication/#workflow-scopes)

Credentials are single tokens in separate files with mode `0400`, `0440`,
`0600`, or `0640`. To create the local key file from an interactive terminal,
use a hidden prompt and exclusive creation.

```sh
python3 - <<'PY'
import getpass
import os

os.umask(0o077)
with open('n8n-api-key', 'x', encoding='utf-8') as handle:
    handle.write(getpass.getpass('n8n API key: ').strip() + '\n')
PY
python3 n8n_guard.py --check-api
```

The API check verifies workflow-list access. Stop the foreground observer before
testing writes. Substitute the real workflow ID and use a separate test database.

```sh
python3 n8n_guard.py --enforce --only-workflow '<workflow-id>' --state ./state/enforcement-test.sqlite3
```

Start the test workflow enough times through a trigger or webhook within its
configured window. Look for `containment_verified` and confirm the workflow is
unpublished in n8n. The guard resumes saved file cursors on later runs.
`--event-read-existing` reads from the start of the active file on first
attachment. Reusing an observation database for enforcement can trigger an
action immediately if retained observations are still within the window and
cross the threshold. Before a new unpublish request, including a retry, the
guard checks that the workflow still exceeds the current disable threshold.
It can verify a previous uncertain attempt by reading the publication state
after the threshold subsides. After verified containment, fresh starts count
toward the next threshold.

## Install with systemd

Edit the local `config.json` before installing it. Configure `files.sources`
and set `state_path` to `/var/lib/n8n-guard/guard.sqlite3`. Relative credential
paths resolve under `/etc/n8n-guard`. Install Node.js system-wide so the service
can find it. Create the account once, then grant it log access as described above
before installing and starting the unit.

```sh
sudo useradd --system --user-group --no-create-home --home-dir /var/lib/n8n-guard --shell /usr/sbin/nologin n8n-guard
```

Run these commands from the checkout once the account can read the logs.

```sh
sudo install -d -m 0755 /opt/n8n-guard
sudo install -d -o root -g n8n-guard -m 0750 /etc/n8n-guard
sudo install -o root -g root -m 0644 n8n_guard.py /opt/n8n-guard/n8n_guard.py
sudo install -o root -g n8n-guard -m 0640 config.json /etc/n8n-guard/config.json
sudo install -o root -g root -m 0644 deploy/n8n-guard.service /etc/systemd/system/n8n-guard.service
sudo -u n8n-guard /usr/bin/python3 /opt/n8n-guard/n8n_guard.py --config /etc/n8n-guard/config.json --check-config
sudo systemctl daemon-reload
sudo systemctl enable --now n8n-guard.service
sudo journalctl -u n8n-guard.service -f
```

The unit blocks access to the standard Docker socket. Systemd creates the
private state directory for the service. Stop any foreground guard before
starting it. For enforcement, set `only` in the installed config to the
workflow IDs you explicitly allow the guard to unpublish, then install the API
key and validate both the configuration and API access.

```sh
sudo install -o root -g n8n-guard -m 0640 n8n-api-key /etc/n8n-guard/n8n-api-key
sudo -u n8n-guard /usr/bin/python3 /opt/n8n-guard/n8n_guard.py --config /etc/n8n-guard/config.json --enforce --check-config
sudo -u n8n-guard /usr/bin/python3 /opt/n8n-guard/n8n_guard.py --config /etc/n8n-guard/config.json --check-api
sudo systemctl edit n8n-guard.service
```

Add this systemd override, then run `sudo systemctl restart n8n-guard.service`.
Remove the override and restart to return to observation mode.

```ini
[Service]
ExecStart=
ExecStart=/usr/bin/python3 -u -B /opt/n8n-guard/n8n_guard.py --config /etc/n8n-guard/config.json --enforce
```

To enable instance-wide enforcement, set `only` to `[]` and use
`--enforce-all` in both the configuration check and the systemd override.
`excluded` and `excluded_modes` still apply. With this flag, any monitored
workflow crossing its threshold can be unpublished, including on startup if
the existing state contains a current breach.

## Health, retention, and upgrades

```sh
sudo systemctl status n8n-guard.service --no-pager
sudo -u n8n-guard /usr/bin/python3 /opt/n8n-guard/n8n_guard.py --config /etc/n8n-guard/config.json --check-health
sudo -u n8n-guard /usr/bin/python3 /opt/n8n-guard/n8n_guard.py --config /etc/n8n-guard/config.json --status
```

For foreground runs, pass the same config and state path as the running guard.
`--check-health` exits with status 1 when a worker is stale, a source is
unhealthy, Jira is unavailable, an action or notification is retrying, or
storage crosses a configured limit. Confirm fresh observations and monitor
`event_file_history_gap`, `event_file_backlog`,
and `event_file_records_rejected` in the logs. Wire the health command and JSON
logs into your own monitoring.

Keep the database and server config across upgrades. Back up state with
SQLite-aware tooling. Observations expire after the longest configured window
plus `collection_overlap_seconds`. Eligible closed incidents expire after
`incident_retention_days` (90 by default). Pending containment and required
undelivered notices are preserved. SQLite reuses freed space, so monitor the
state directory and set separate retention for journald and n8n event files.

An older config that uses `jira.system` needs to replace it with
`jira.custom_fields` containing the actual Jira field ID and value. Set
`jira.enabled` explicitly to keep sending notifications.

## Optional Jira notifications

Set `jira.enabled` to `true`, then configure `base_url`, `project_key`,
`issue_type`, and `token_file` under `jira`. Use `api_version: 2` and
`auth: "bearer"` for Jira Data Center with a personal access token, or
`api_version: 3` and `auth: "basic"` for Jira Cloud with an API token and
`email` set to the account email. Give the service account permission to browse
the project, create and edit issues, and add comments. If the create screen
requires custom fields, map each field ID to the JSON value its Jira schema
accepts. An empty `custom_fields` object works when your project has no such
requirements.

Create the token file with the same permissions and hidden prompt as the n8n
key, changing the filename to `jira-token`. For the service, install it with
`sudo install -o root -g n8n-guard -m 0640 jira-token /etc/n8n-guard/jira-token`.
Use `--check-jira` with the deployment config to verify identity, project, and
permissions. Test issue creation in a dedicated project to verify its fields.

Jira receives warning incidents and successful, verified containment as separate
tickets. A later incident for the same workflow and threshold can update and
comment on the matching open issue. The guard matches the
`n8n-execution-guard` label, the exact workflow URL, and the status line in the
description. Keep these fields intact. The description includes workflow
metadata and timing, so use a project with the appropriate visibility.

An unavailable Jira worker reports `jira_worker_unavailable` in health output
and retries startup. Collection and containment continue, including when the
Jira token file is missing. Delivery retries are independent of containment.
An ambiguous create or comment is reconciled against Jira before any retry
could duplicate it. Unresolved outcomes log `jira_delivery_failed` and block
later notices for that workflow.
Enabling Jira can deliver notices retained from earlier observation runs.
