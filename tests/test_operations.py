"""Retention, upgrade, delivery monitoring and read-only health checks."""
import contextlib
import dataclasses
import io
import json
import logging
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest import mock

import n8n_guard as g
from config_helpers import write_config


class OperationsTests(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.temp = tempfile.TemporaryDirectory()
        self.settings = g.Settings(base_url="https://n8n.test.invalid", state_path=Path(self.temp.name) / "guard.sqlite3", jira_enabled=False,
                                   docker=g.DockerSettings(sources={"worker": "/events.log"}))
        self.store = g.Store(self.settings.state_path, self.settings.base_url)
        self.config = write_config(Path(self.temp.name) / "config.json")
        self.now = time.time()

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()
        logging.disable(logging.NOTSET)

    def incident(self, name, **changes):
        values = dict(id=name, workflow_id=name, workflow_name=name,
                      opened_at=self.now - 100 * 86400, last_above=self.now - 100 * 86400,
                      closed_at=self.now - 91 * 86400, severity="warning", count=0, peak=30,
                      window_seconds=300, warning=30, disable=50, action="none")
        values.update(changes)
        with self.store.db:
            self.store.db.execute("INSERT INTO incidents (" + ",".join(values) + ") VALUES (" +
                                  ",".join("?" for _ in values) + ")", tuple(values.values()))

    def remaining(self):
        return {row[0] for row in self.store.db.execute("SELECT id FROM incidents")}

    def health(self, settings=None, now=None):
        return g.health_snapshot(settings or self.settings, self.store.db, self.now if now is None else now)

    def start(self, settings=None):
        guard = g.Guard(settings or self.settings, self.store, None)
        guard.tick()
        return guard

    def test_closed_incident_retention_protects_pending_work_and_recent_records(self):
        self.incident("expired")
        self.incident("delivered", notification_required=1, notified_version=1)
        self.incident("recent", closed_at=self.now - 89 * 86400)
        self.incident("open", closed_at=None)
        self.incident("pending", action="pending")
        self.incident("outbox", notification_required=1)
        self.incident("ambiguous_jira", create_attempted=1)
        self.incident("jira_update", jira_key="AUTO-1")
        self.store.maintain(self.settings, self.now)
        self.assertEqual(self.remaining(), {"recent", "open", "pending", "outbox", "ambiguous_jira", "jira_update"})

    def test_cleanup_is_batched_and_respects_custom_retention(self):
        for i in range(5):
            self.incident(str(i))
        self.store.maintain(dataclasses.replace(self.settings, maintenance_batch_size=2), self.now)
        self.assertEqual(len(self.remaining()), 3)
        self.store.maintain(dataclasses.replace(self.settings, incident_retention_days=120), self.now)
        self.assertEqual(len(self.remaining()), 3)
        self.store.maintain(self.settings, self.now)
        self.assertEqual(self.remaining(), set())

    def test_enabling_jira_preserves_previously_unnotified_closed_incidents(self):
        self.incident("historical")
        settings = dataclasses.replace(self.settings, jira_enabled=True)
        self.start(settings)
        # Turning Jira off again must not silently drop the promised update.
        self.store.maintain(self.settings, self.now)
        self.assertEqual(self.remaining(), {"historical"})

    def test_legacy_database_migration_preserves_unclassified_notification_backlog(self):
        self.incident("legacy")
        with self.store.db:
            self.store.db.execute("ALTER TABLE incidents DROP COLUMN notification_required")
        self.store.close()
        self.store = g.Store(self.settings.state_path, self.settings.base_url)
        self.store.maintain(self.settings, self.now)
        self.assertEqual(self.remaining(), {"legacy"})
        self.assertEqual(self.store.db.execute("SELECT notification_required FROM incidents").fetchone()[0], 1)
        # The upgrade is repeatable without resetting the notification state.
        self.store.close()
        self.store = g.Store(self.settings.state_path, self.settings.base_url)
        self.assertEqual(self.remaining(), {"legacy"})

    def test_observation_name_upgrade_preserves_execution_counts(self):
        self.store.ingest([g.Observation("1", "wf", self.now - 1, self.now, "trigger")], self.settings, self.now)
        with self.store.db:
            self.store.db.execute("ALTER TABLE observations DROP COLUMN workflow_name")
        self.store.close()
        self.store = g.Store(self.settings.state_path, self.settings.base_url)
        row = self.store.db.execute("SELECT execution_id,workflow_name FROM observations").fetchone()
        self.assertEqual(tuple(row), ("1", ""))

    def test_observations_expire_at_window_plus_overlap_without_new_events(self):
        self.store.ingest([g.Observation("old", "wf", self.now - 1, self.now, "trigger")], self.settings, self.now)
        self.store.maintain(self.settings, self.now + 328)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM observations").fetchone()[0], 1)
        self.store.maintain(self.settings, self.now + 329)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM observations").fetchone()[0], 0)

    def test_longer_workflow_window_extends_observation_retention(self):
        settings = dataclasses.replace(self.settings, overrides={"wf": {"window_seconds": 600}})
        self.store.ingest([g.Observation("1", "wf", self.now - 400, self.now, "trigger")], settings, self.now)
        self.store.maintain(settings, self.now)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM observations").fetchone()[0], 1)

    def test_new_incidents_record_notification_requirement(self):
        for enabled in (False, True):
            name = str(enabled)
            settings = dataclasses.replace(self.settings, jira_enabled=enabled)
            self.store.ingest([g.Observation(name + str(i), name, self.now - 1, self.now, "trigger")
                               for i in range(30)], settings, self.now)
            self.store.evaluate(settings, self.now)
            row = self.store.db.execute("SELECT notification_required FROM incidents WHERE workflow_id=?", (name,)).fetchone()
            self.assertEqual(row[0], int(enabled))

    def test_health_reports_stale_worker_collection_failure_and_recovery(self):
        guard = self.start()
        self.assertTrue(self.health()["healthy"])
        self.assertIn("worker_stale", self.health(now=self.now + 120)["issues"])
        guard.tick(collection_ok=False)
        self.assertIn("collection_failed", self.health()["issues"])
        guard.tick(collection_ok=True)
        self.assertTrue(self.health()["healthy"])

    def test_health_reports_partial_source_failure(self):
        guard = self.start()
        guard.tick(sources={"healthy": 2, "total": 3})
        self.assertIn("event_sources_unhealthy", self.health()["issues"])
        guard.tick(sources={"healthy": 3, "total": 3})
        self.assertTrue(self.health()["healthy"])

    def test_health_reports_action_and_jira_retries_and_storage(self):
        self.incident("retry", closed_at=None, action="pending", next_action=self.now + 10)
        self.incident("jira", notification_required=1, next_notification=self.now + 10)
        self.start(dataclasses.replace(self.settings, storage_warning_bytes=1, min_free_disk_bytes=10**30))
        report = self.health()
        self.assertTrue({"containment_retrying", "jira_backlog_disabled", "jira_delivery_retrying",
                         "state_size_high", "disk_space_low"}.issubset(report["issues"]))
        self.assertEqual(report["pending_actions"], 1)
        self.assertGreater(report["storage"]["file_bytes"]["database"], 0)

    def test_jira_worker_retries_startup_and_recovers_from_unexpected_delivery_error(self):
        settings = dataclasses.replace(self.settings, jira_enabled=True,
                                       jira=dataclasses.replace(self.settings.jira, retry_seconds=0.01))
        stop, ready = threading.Event(), threading.Event()
        client = mock.Mock()
        worker_states = []

        def deliver(*args):
            worker_states.append(ready.is_set())
            if callback.call_count == 1:
                raise RuntimeError("Temporary worker failure")
            stop.set()

        with mock.patch.object(g, "JiraClient", side_effect=[FileNotFoundError, client, client]) as build, \
                mock.patch.object(g, "deliver_notifications", side_effect=deliver) as callback:
            worker = threading.Thread(target=g.notification_loop, args=(settings, stop, ready))
            worker.start()
            try:
                self.assertTrue(stop.wait(2), "Jira worker did not recover")
            finally:
                stop.set()
                worker.join(2)
        self.assertFalse(worker.is_alive())
        self.assertEqual(build.call_count, 3)
        self.assertEqual(callback.call_count, 2)
        self.assertEqual(worker_states, [True, True])
        self.assertFalse(ready.is_set())

    def test_cli_health_checks_actual_runtime_enforcement_without_api_or_listener(self):
        self.start(dataclasses.replace(self.settings, enforce=True))
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = g.main(["--config", str(self.config), "--state", str(self.settings.state_path), "--check-health"])
        self.assertEqual(code, 0)
        self.assertTrue(json.loads(output.getvalue())["enforce"])
        with self.store.db:
            self.store.db.execute("INSERT INTO metadata VALUES ('runtime_stopped_at', ?)", (g.iso(self.now),))
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(g.main(["--config", str(self.config), "--state", str(self.settings.state_path), "--check-health"]), 1)
        self.assertIn("guard_stopped", json.loads(output.getvalue())["issues"])

    def test_missing_health_database_is_not_created(self):
        path = Path(self.temp.name) / "missing.sqlite3"
        self.assertEqual(g.main(["--config", str(self.config), "--state", str(path), "--check-health"]), 1)
        self.assertFalse(path.exists())

    def test_unresolved_old_notice_blocks_only_later_incidents_for_same_workflow(self):
        self.incident("old", workflow_id="wf", next_notification=self.now + 30)
        self.incident("later", workflow_id="wf", opened_at=self.now - 10, closed_at=None)
        self.incident("other", workflow_id="other", closed_at=None)
        due = {row["id"] for row in self.store.pending_notifications(self.now)}
        self.assertEqual(due, {"other"})
        with self.store.db:
            self.store.db.execute("UPDATE incidents SET notified_version=version WHERE id='old'")
        due = {row["id"] for row in self.store.pending_notifications(self.now)}
        self.assertEqual(due, {"later", "other"})

    def test_delivery_records_expire_with_delivered_incident(self):
        self.incident("delivered", notification_required=1, notified_version=1)
        with self.store.db:
            self.store.db.execute("""INSERT INTO jira_deliveries
                (incident_id,version,operation,issue_key,marker,fields,attempted,completed)
                VALUES ('delivered',1,'create','OPS-1','retention-test','{}',1,1)""")
        self.store.maintain(self.settings, self.now)
        self.assertEqual(self.remaining(), set())
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM jira_deliveries").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
