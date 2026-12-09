"""Exercise the exact container reader against temporary files using local Node."""
import contextlib
import dataclasses
import json
import logging
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from unittest import mock

import n8n_guard as g
from config_helpers import EXAMPLE_CONFIG_PATH, write_config
from test_api import server


def event(execution_id="1", workflow="wf", when=None, mode="trigger", workflow_name=None):
    document = {"__type": "$$EventMessageWorkflow", "eventName": "n8n.workflow.started",
            "id": "delivery-" + execution_id, "ts": g.iso(time.time() - 1 if when is None else when),
            "payload": {"executionId": execution_id, "workflowId": workflow, "mode": mode, "isManual": mode == "manual"}}
    if workflow_name is not None:
        document["payload"]["workflowName"] = workflow_name
    return document


class FakeClient:
    def __init__(self):
        self.active = True
        self.disabled = []

    def workflow(self, workflow_id):
        return {"id": workflow_id, "name": "test", "activeVersionId": "v1" if self.active else None}

    published = staticmethod(g.N8nClient.published)

    def disable(self, workflow_id):
        self.disabled.append(workflow_id)
        self.active = False


@unittest.skipUnless(shutil.which("node"), "Local Node required for read-only reader tests")
class EventFileTests(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.path = self.root / "n8nEventLog-worker.log"
        self.path.touch()
        self.settings = g.Settings(base_url="https://n8n.test.invalid", state_path=self.root / "state.sqlite3", default_policy=g.Policy(3, 5, 300), jira_enabled=False)
        self.store = g.Store(self.settings.state_path, self.settings.base_url)
        self.client = FakeClient()
        self.guard = g.Guard(self.settings, self.store, self.client)
        self.reader = g.EventFiles({"worker": str(self.path)}, read_existing=True, config=self.settings.docker)
        self.real_run = subprocess.run

        def local_container(command, **kwargs):
            self.assertEqual(command[:4], ["docker", "--host", self.settings.docker.endpoint, "exec"])
            self.assertIn(command[4], {"worker", "worker2"})
            self.assertEqual(command[5:7], ["node", "-e"])
            return self.real_run(command[5:], **kwargs)

        self.patch = mock.patch.object(g.subprocess, "run", side_effect=local_container)
        self.patch.start()

    def tearDown(self):
        self.patch.stop()
        self.store.close()
        self.temp.cleanup()
        logging.disable(logging.NOTSET)

    def write(self, *events):
        with self.path.open("a", encoding="utf-8") as file:
            for value in events:
                file.write(json.dumps(value) + "\n")

    def collect(self):
        self.reader.collect_source(self.guard, "worker", str(self.path))

    def ids(self):
        return {row[0] for row in self.store.db.execute("SELECT execution_id FROM observations")}

    def test_reads_real_event_envelope_and_checkpoint_deduplicates(self):
        self.write(event("1"), event("2"))
        self.collect()
        self.collect()
        self.assertEqual(self.ids(), {"1", "2"})
        self.assertEqual(self.reader.stats["worker"]["starts_received"], 2)

    def test_warning_summary_uses_name_from_event_file_without_api_lookup(self):
        self.write(*(event(str(i), workflow_name="My workflow 4") for i in range(3)))
        self.collect()
        incident = self.store.db.execute("SELECT * FROM incidents").fetchone()
        notice = json.loads(self.store.db.execute("SELECT fields FROM jira_deliveries").fetchone()[0])
        self.assertEqual(incident["workflow_name"], "My workflow 4")
        self.assertTrue(notice["summary"].endswith(": My workflow 4"))
        self.assertEqual(self.client.disabled, [])

    def test_missing_or_invalid_name_does_not_drop_starts(self):
        self.write(event("1"), event("2", workflow_name={"unexpected": "metadata"}),
                   event("3", workflow_name=" \n "))
        self.collect()
        self.assertEqual(self.ids(), {"1", "2", "3"})
        self.assertEqual(self.store.db.execute("SELECT workflow_name FROM incidents").fetchone()[0], "wf")

    def test_duplicate_delivery_can_supply_missing_name_without_incrementing_count(self):
        self.write(event("1"))
        self.collect()
        self.write(event("1", workflow_name="My workflow 4"))
        self.collect()
        self.assertEqual(self.ids(), {"1"})
        self.assertEqual(self.store.db.execute("SELECT workflow_name FROM observations").fetchone()[0], "My workflow 4")

    def test_fresh_tail_skips_history_then_reads_new_events(self):
        self.write(event("old"))
        self.reader.read_existing = False
        self.collect()
        self.assertEqual(self.ids(), set())
        self.write(event("new"))
        self.collect()
        self.assertEqual(self.ids(), {"new"})

    def test_partial_line_waits_for_newline_without_losing_record(self):
        raw = json.dumps(event("1"))
        self.path.write_text(raw[:40])
        self.collect()
        self.assertEqual(self.ids(), set())
        with self.path.open("a") as file:
            file.write(raw[40:] + "\n")
        self.collect()
        self.assertEqual(self.ids(), {"1"})

    def test_initial_tail_in_partial_record_skips_only_that_record(self):
        raw = json.dumps(event("old"))
        self.path.write_text(raw[:40])
        self.reader.read_existing = False
        self.collect()
        with self.path.open("a") as file:
            file.write(raw[40:] + "\n")
        self.write(event("new"))
        self.collect()
        self.assertEqual(self.ids(), {"new"})

    def test_rotation_drains_unread_archived_tail_then_current_file(self):
        self.write(event("1"))
        self.collect()
        self.write(event("2"))
        self.path.rename(self.root / "n8nEventLog-worker-1.log")
        self.write(event("3"))
        self.collect()
        self.assertEqual(self.ids(), {"1", "2", "3"})

    def test_multiple_retained_rotations_are_drained_in_order(self):
        self.write(event("1"))
        self.collect()
        self.write(event("2"))
        self.path.rename(self.root / "n8nEventLog-worker-2.log")
        self.write(event("3"))
        self.path.rename(self.root / "n8nEventLog-worker-1.log")
        self.write(event("4"))
        self.collect()
        self.assertEqual(self.ids(), {"1", "2", "3", "4"})

    def test_truncation_is_reported_and_new_file_is_read(self):
        first = event("1")
        first["padding"] = "x" * 1000
        self.write(first)
        self.collect()
        key = self.reader.cursor_key("worker", str(self.path))
        cursor = json.loads(self.store.db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()[0])
        self.path.write_text(json.dumps(event("2")) + "\n")
        result = self.reader.snapshot("worker", str(self.path), cursor)
        self.assertEqual(result["gap"], "file_truncated_or_invalid_cursor")
        self.collect()
        self.assertEqual(self.ids(), {"1", "2"})

    def test_irrecoverable_rotation_gap_is_reported(self):
        self.write(event("1"))
        self.collect()
        key = self.reader.cursor_key("worker", str(self.path))
        cursor = json.loads(self.store.db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()[0])
        self.path.rename(self.root / "unrelated.log")
        self.write(event("2"))
        result = self.reader.snapshot("worker", str(self.path), cursor)
        self.assertEqual(result["gap"], "previous_file_no_longer_retained")

    def test_restart_resumes_committed_cursor(self):
        self.write(event("1"))
        self.collect()
        self.store.close()
        self.store = g.Store(self.settings.state_path, self.settings.base_url)
        self.guard = g.Guard(self.settings, self.store, self.client)
        self.reader = g.EventFiles({"worker": str(self.path)}, read_existing=True, config=self.settings.docker)
        self.write(event("2"))
        self.collect()
        self.assertEqual(self.ids(), {"1", "2"})
        self.assertEqual(self.reader.stats["worker"]["starts_received"], 1)

    def test_checkpoint_and_observations_roll_back_together(self):
        self.write(event("1"), event("future", when=time.time() + 100))
        with self.assertRaises(ValueError):
            self.collect()
        self.assertEqual(self.ids(), set())
        key = self.reader.cursor_key("worker", str(self.path))
        self.assertIsNone(self.store.db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone())

    def test_confirms_audits_stale_manual_and_bad_records_do_not_inflate_count(self):
        self.write({"__type": "$$EventMessageConfirm"}, {"eventName": "n8n.audit.user.loggedin"},
                   event("stale", when=time.time() - 400), event("manual", mode="manual"), event("valid"))
        with self.path.open("a") as file:
            file.write("bad json\n")
        self.collect()
        self.assertEqual(self.ids(), {"valid"})
        self.assertEqual(self.reader.stats["worker"]["invalid_records"], 1)

    def test_reader_returns_only_start_metadata_without_audit_secrets(self):
        self.write({"eventName": "n8n.audit.credentials.created", "payload": {"secret": "do-not-return"}}, event("1"))
        result = self.reader.snapshot("worker", str(self.path), None)
        self.assertNotIn("do-not-return", json.dumps(result))
        self.assertEqual(len(result["events"]), 1)

    def test_oversized_line_is_bounded_then_next_event_is_read(self):
        self.path.write_text("x" * 1024 + "\n")
        self.write(event("1"))
        self.reader.config = dataclasses.replace(self.reader.config, read_bytes=512)
        self.collect()
        self.assertEqual(self.ids(), {"1"})
        self.assertGreater(self.reader.stats["worker"]["invalid_records"], 0)

    def test_incomplete_archived_record_does_not_block_current_file(self):
        self.collect()
        self.path.write_text("incomplete record")
        self.path.rename(self.root / "n8nEventLog-worker-1.log")
        self.write(event("1"))
        self.collect()
        self.assertEqual(self.ids(), {"1"})

    def test_same_execution_from_two_containers_counts_once(self):
        second = self.root / "second.log"
        sources = {"worker": str(self.path), "worker2": str(second)}
        reader = g.EventFiles(sources, read_existing=True, config=self.settings.docker)
        self.write(event("1"))
        second.write_bytes(self.path.read_bytes())
        for container, path in sources.items():
            reader.collect_source(self.guard, container, path)
        self.assertEqual(self.ids(), {"1"})

    def test_threshold_enforcement_and_dry_run_share_counter(self):
        self.write(*(event(str(i)) for i in range(5)))
        self.collect()
        row = self.store.db.execute("SELECT * FROM incidents").fetchone()
        self.assertEqual(row["action"], "would_disable")
        self.assertEqual(self.client.disabled, [])
        self.guard.settings = dataclasses.replace(self.settings, enforce=True)
        self.collect()
        self.assertEqual(self.client.disabled, ["wf"])

    def test_one_shot_mode_reports_missing_file(self):
        code = g.event_files_loop(self.guard, threading.Event(), {"worker": str(self.root / "missing.log")}, once=True)
        self.assertEqual(code, 1)

    def test_interrupted_read_during_shutdown_is_not_a_source_failure(self):
        stop = threading.Event()

        def interrupted(*_):
            stop.set()
            raise ValueError("Docker reader returned no response")

        with mock.patch.object(g.EventFiles, "snapshot", side_effect=interrupted), \
                mock.patch.object(g, "emit") as emit, mock.patch.object(self.guard, "contain") as contain:
            code = g.event_files_loop(self.guard, stop, {"worker": str(self.path)})
        self.assertEqual(code, 0)
        self.assertFalse(any(call.args[1] == "event_file_read_failed" for call in emit.call_args_list))
        contain.assert_not_called()

    def test_stop_after_successful_read_defers_processing_until_restart(self):
        stop = threading.Event()

        def stopped(*_):
            stop.set()
            return {"events": [event("1")], "cursor": {"identity": "x", "offset": 1},
                    "invalid_lines": 0, "lines_read": 1, "initialized": True, "gap": None, "backlog": False}

        with mock.patch.object(g.EventFiles, "snapshot", side_effect=stopped), \
                mock.patch.object(self.guard, "contain") as contain:
            self.assertEqual(g.event_files_loop(self.guard, stop, {"worker": str(self.path)}), 0)
        self.assertEqual(self.ids(), set())
        contain.assert_not_called()

    def test_cli_dry_run_needs_no_api_key_or_listener_and_scopes_workflow(self):
        self.write(*(event(str(i)) for i in range(5)), event("other", workflow="another"))
        state = self.root / "cli.sqlite3"
        with mock.patch.object(g.signal, "signal"), mock.patch.object(g, "DEFAULT_CONFIG_PATH", write_config(self.root / "config.json")), \
                mock.patch.object(g.JsonHttp, "request", side_effect=AssertionError("No HTTP call in dry-run")):
            code = g.main(["--once", "--dry-run", "--event-read-existing",
                           "--event-log", "worker=" + str(self.path), "--only-workflow", "wf", "--state", str(state)])
        self.assertEqual(code, 0)
        connection = g.sqlite3.connect(state)
        try:
            workflows = connection.execute("SELECT DISTINCT workflow_id FROM observations").fetchall()
            self.assertEqual(workflows, [("wf",)])
        finally:
            connection.close()

    def test_cli_jira_enabled_uses_config_token_and_stops_worker_cleanly(self):
        token = self.root / "jira-token"
        token.write_text("test-secret\n")
        token.chmod(0o600)
        config = write_config(self.root / "config.json", jira_enabled=True)
        def wait_for_stop(settings, client, store, stop):
            stop.wait(10)
        with mock.patch.object(g.signal, "signal"), \
                mock.patch.object(g, "deliver_notifications", side_effect=wait_for_stop) as worker:
            code = g.main(["--config", str(config), "--once", "--event-log", "worker=" + str(self.path)])
        self.assertEqual(code, 0)
        settings, client, _, stop = worker.call_args.args
        self.assertEqual(settings.jira.token_file, token)
        self.assertEqual(client.http.headers["Authorization"], "Bearer test-secret")
        self.assertTrue(stop.is_set())

    def test_cli_enforcement_reads_key_file_and_contains_only_selected_workflow(self):
        self.write(*(event(str(i)) for i in range(50)),
                   *(event("other-" + str(i), workflow="another") for i in range(50)))
        credential = self.root / "n8n-api-key"
        credential.write_text("test-secret\n")
        credential.chmod(0o600)
        state = self.root / "cli-enforce.sqlite3"
        with server() as (api, base), mock.patch.object(g, "DEFAULT_CONFIG_PATH", write_config(self.root / "config.json", base_url=base)), \
                mock.patch.object(g.signal, "signal"):
            code = g.main(["--once", "--enforce", "--event-read-existing",
                           "--api-key-file", str(credential), "--event-log", "worker=" + str(self.path),
                           "--only-workflow", "wf", "--state", str(state)])
            self.assertEqual(code, 0)
            self.assertEqual(api.unpublishes, 1)
            self.assertFalse(api.active)
        with contextlib.closing(g.sqlite3.connect(state)) as db:
            self.assertEqual(db.execute("SELECT DISTINCT workflow_id FROM observations").fetchall(), [("wf",)])
            self.assertEqual(db.execute("SELECT action FROM incidents").fetchone()[0], "verified")

    def test_local_cli_enforces_without_docker_or_a_jira_token(self):
        self.write(*(event(str(i)) for i in range(20)))
        key = self.root / "n8n-api-key"
        key.write_text("test-secret\n")
        key.chmod(0o600)
        state = self.root / "local-enforce.sqlite3"
        with server() as (api, base), mock.patch.object(g.signal, "signal"), \
                mock.patch.object(g.subprocess, "run", wraps=self.real_run) as run:
            config = write_config(self.root / "config.json", base_url=base, jira_enabled=True, local=True)
            code = g.main(["--config", str(config), "--once", "--enforce", "--event-read-existing",
                           "--only-workflow", "wf", "--state", str(state), "--event-log", "worker=" + str(self.path)])
            self.assertEqual(code, 0)
            self.assertEqual(api.unpublishes, 1)
            self.assertTrue(run.called)
            self.assertTrue(all(call.args[0][:2] == ["node", "-e"] for call in run.call_args_list))
            self.assertFalse((self.root / "jira-token").exists())
        with contextlib.closing(g.sqlite3.connect(state)) as db:
            settings = dataclasses.replace(g.load_config(config), state_path=state)
            report = g.health_snapshot(settings, db, time.time())
            self.assertEqual(report["input"], "local-event-files")
            self.assertIn("jira_worker_unavailable", report["issues"])
            self.assertIsNotNone(db.execute("SELECT 1 FROM metadata WHERE key LIKE 'local_event_cursor:%'").fetchone())

    def test_local_reader_requires_a_regular_event_file(self):
        link = self.root / "linked.log"
        link.symlink_to(self.path)
        reader = g.EventFiles({"worker": str(link)}, config=g.EventFileSettings())
        with mock.patch.object(g.subprocess, "run", wraps=self.real_run):
            with self.assertRaisesRegex(ValueError, "ELOOP"):
                reader.snapshot("worker", str(link), None)

    def test_enforce_all_covers_multiple_workflows_and_respects_exclusions(self):
        for workflow_id in ("wf", "another", "excluded", "manual"):
            mode = "manual" if workflow_id == "manual" else "trigger"
            self.write(*(event(f"{workflow_id}-{i}", workflow=workflow_id, mode=mode) for i in range(20)))
        config = write_config(self.root / "config.json")
        data = json.loads(config.read_text())
        data["excluded"] = ["excluded"]
        config.write_text(json.dumps(data))
        key = self.root / "n8n-api-key"
        key.write_text("test-secret\n")
        key.chmod(0o600)
        client = mock.Mock(spec=g.N8nClient)
        unpublished = set()
        client.disable.side_effect = unpublished.add
        client.published.side_effect = g.N8nClient.published
        client.workflow.side_effect = lambda workflow_id: {
            "id": workflow_id, "active": workflow_id not in unpublished,
        }
        with mock.patch.object(g, "N8nClient", return_value=client) as create, mock.patch.object(g.signal, "signal"):
            code = g.main(["--config", str(config), "--enforce-all", "--once", "--event-read-existing",
                           "--event-log", "worker=" + str(self.path)])
        self.assertEqual(code, 0)
        self.assertEqual(unpublished, {"wf", "another"})
        settings, api_key = create.call_args.args
        self.assertEqual(api_key, "test-secret")
        with contextlib.closing(g.sqlite3.connect(settings.state_path)) as db:
            self.assertTrue(g.health_snapshot(settings, db, time.time())["enforce_all"])


class EventSourceArgumentTests(unittest.TestCase):
    def test_example_config_uses_single_host_file_source(self):
        settings = g.load_config(EXAMPLE_CONFIG_PATH).validate()
        self.assertEqual(settings.event_files.input_name, "local-event-files")
        self.assertEqual(settings.event_files.sources, {"n8n": "/srv/n8n-event-logs/n8nEventLog.log"})

    def test_explicit_sources_require_absolute_paths_and_valid_container_names(self):
        self.assertEqual(g.event_sources(["worker=/var/log/events.log"], {}), {"worker": "/var/log/events.log"})
        for values in (["bad"], ["worker=relative"], ["--privileged=/events.log"], ["worker=/a", "worker=/b"]):
            with self.assertRaises(ValueError):
                g.event_sources(values, {})


if __name__ == "__main__":
    unittest.main()
