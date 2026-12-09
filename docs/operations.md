# Operations

Start with the [quick start](../README.md#quick-start) and verify fresh observations
before testing containment. Treat the guard's Docker access as privileged.
Membership in the `docker` group grants control of the Docker daemon.

## Verify enforcement on a test workflow

Set thresholds for the deployment and choose a disposable published workflow.
Keep `jira.enabled` set to `false` if you only want to test containment. Provide
an n8n API key with permission to read and unpublish every in-scope workflow.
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
action immediately if retained observations already cross the threshold.
After verified containment, fresh starts count toward the next threshold.

## Install with systemd

Edit the local `config.json` before installing it. Set `state_path` to
`/var/lib/n8n-guard/guard.sqlite3`. Relative credential paths in the installed
config resolve under `/etc/n8n-guard`. Run these commands from the checkout on a
host with a system-wide Docker service and socket. Create the account once.

```sh
sudo useradd --system --user-group --no-create-home --home-dir /var/lib/n8n-guard --shell /usr/sbin/nologin n8n-guard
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

The unit gives the service the `docker` supplementary group and systemd creates
its private state directory. Stop any foreground guard before starting it.
For enforcement, first install the key and run the API check.

```sh
sudo install -o root -g n8n-guard -m 0640 n8n-api-key /etc/n8n-guard/n8n-api-key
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

## Health, retention, and upgrades

```sh
sudo systemctl status n8n-guard.service --no-pager
sudo -u n8n-guard /usr/bin/python3 /opt/n8n-guard/n8n_guard.py --config /etc/n8n-guard/config.json --check-health
sudo -u n8n-guard /usr/bin/python3 /opt/n8n-guard/n8n_guard.py --config /etc/n8n-guard/config.json --status
```

For foreground runs, pass the same config and state path as the running guard.
`--check-health` exits with status 1 when a worker is stale, a source is
unhealthy, an action or Jira notification is retrying, or storage crosses a
configured limit. Readable files alone do not establish event delivery. Confirm
fresh observations and monitor `event_file_history_gap`, `event_file_backlog`,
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

Delivery retries are independent of containment. An ambiguous create or comment
is reconciled against Jira before any retry could duplicate it. Unresolved
outcomes log `jira_delivery_failed` and block later notices for that workflow.
Enabling Jira can deliver notices retained from earlier observation runs.
