# n8n Execution Guard

Catch runaway workflows on self-hosted n8n. The guard counts distinct execution
starts per workflow in a rolling window, logs a warning at the first threshold,
and can unpublish the workflow at the second. It runs alongside Docker-hosted
n8n as a small Python service with no third-party Python dependencies.

| Example policy | Result for one workflow |
| --- | --- |
| 10 starts in 5 minutes | Log a warning and optionally notify Jira |
| 20 starts in 5 minutes | Log the higher threshold. With enforcement enabled, unpublish and verify via the n8n API |

The guard reads `n8n.workflow.started` events from local container files and
uses SQLite to preserve execution counts, file cursors, and pending actions
across restarts. Manual and evaluation executions are excluded by default.

## Quick start

Use a Linux host with Python 3.10+, the Docker CLI and access to the local Docker
daemon. The n8n containers need Node.js and readable structured event logs. The
event format was verified against n8n 2.45.5. Check delivery with your own n8n
version before enabling enforcement.

From the checkout, copy the example into an ignored local config file.

```sh
test -e config.json || cp config.example.json config.json
```

Set `base_url` to your n8n URL. In `docker.sources`, map your container names to
the absolute event log paths **inside** those containers. The example uses a
single container named `n8n`. For queue mode, include the main and all workers
that emit execution events. Give each writer a separate log file if containers
share a writable volume. Confirm that the files contain `n8n.workflow.started`
records. The guard reads local files and requires no streaming destination of
its own. [n8n event log documentation](https://docs.n8n.io/administer/observe-and-log/stream-logs-to-external-systems/)

```sh
python3 n8n_guard.py --check-config
python3 n8n_guard.py --dry-run
```

Start a test workflow through a trigger or webhook and look for
`event_files_heartbeat` with `observations_inserted` increasing. The first run
starts at the end of the files. By default, observation requires no API keys
or tokens. Press Ctrl+C to stop.

## Configure a policy

| Setting | Purpose |
| --- | --- |
| `default_policy` | Positive integers for `warning`, `disable` and `window_seconds`. `warning` must be below `disable`. |
| `only`, `excluded` | Include or exclude workflow IDs. An empty `only` includes every observed workflow. |
| `overrides` | Per-workflow overrides for any of the three policy settings. |
| `excluded_modes` | Set which n8n execution modes to skip. |
| `state_path` | Persistent SQLite database. Use a separate database per n8n instance. |
| `api_key_file`, `jira.token_file` | Paths to protected credential files. |
| `jira.enabled` | Enable Jira notifications explicitly, including warnings in observation mode. |

Settings are loaded on startup. Run `--check-config` after edits, then restart.
Relative credential and database paths resolve beside the config file. Use
`--config` to select a different file.

## Deploy and operate

The [operations guide](docs/operations.md) covers systemd, credential setup,
scoped enforcement tests, health checks, upgrades, and optional Jira delivery.
The supplied service starts in observation mode.

This is a reactive guard. Starts may exceed the threshold before the next poll,
and log rotation gaps or container replacement can lose observations.
Unpublishing leaves running and queued work in place. It only blocks future
invocations that require publication, and the guard leaves republishing to the
operator. Run one guard process per n8n instance.

## Development

```sh
python3 -m unittest discover -s tests -v
```

Tests use temporary files, local Node.js for the event reader, and loopback mock
HTTP servers. They require neither Docker nor a live n8n or Jira instance.

[MIT License](LICENSE)
