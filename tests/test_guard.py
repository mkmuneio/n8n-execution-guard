"""Rolling-window decisions, restart persistence and workflow scope."""
import dataclasses
import logging
from pathlib import Path
import tempfile
import time
import unittest

import n8n_guard as g


class GuardTests(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.temp = tempfile.TemporaryDirectory()
        self.settings = g.Settings(base_url="https://n8n.test.invalid", state_path=Path(self.temp.name) / "state.sqlite3",
                                   default_policy=g.Policy(3, 5, 300), quiet_seconds=10, jira_enabled=False)
        self.store = g.Store(self.settings.state_path, self.settings.base_url)
        self.now = time.time()

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()
        logging.disable(logging.NOTSET)

    def add(self, count, *, started=None, mode="trigger", workflow="wf", prefix=""):
        started = self.now - 1 if started is None else started
        self.store.ingest([g.Observation(prefix + str(i), workflow, started, self.now, mode)
                           for i in range(count)], self.settings, self.now)

    def incident(self):
        return self.store.db.execute("SELECT * FROM incidents ORDER BY opened_at DESC").fetchone()

    def test_warning_escalation_dedup_and_dry_run(self):
        self.add(3)
        self.store.evaluate(self.settings, self.now)
        first = self.incident()
        self.assertEqual(first["severity"], "warning")
        self.add(3)
        self.store.evaluate(self.settings, self.now)
        self.assertEqual(self.incident()["count"], 3)
        self.add(5)
        self.store.evaluate(self.settings, self.now)
        result = self.incident()
        self.assertEqual(result["id"], first["id"])
        self.assertEqual(result["severity"], "disable")
        self.assertEqual(result["action"], "would_disable")

    def test_exact_rolling_boundary_and_future_time(self):
        self.add(3, started=self.now - 300, prefix="old")
        self.add(2, started=self.now - 299.9, prefix="recent")
        self.store.evaluate(self.settings, self.now)
        self.assertIsNone(self.incident())
        with self.assertRaises(ValueError):
            self.add(3, started=self.now + 100)

    def test_window_crosses_wall_clock_bucket_boundary(self):
        self.add(3, started=self.now - 200, prefix="a")
        self.add(2, started=self.now - 10, prefix="b")
        self.store.evaluate(self.settings, self.now)
        self.assertEqual(self.incident()["severity"], "disable")

    def test_restart_preserves_counts_and_incident(self):
        self.add(3)
        self.store.evaluate(self.settings, self.now)
        first_id = self.incident()["id"]
        self.store.close()
        self.store = g.Store(self.settings.state_path, self.settings.base_url)
        self.add(5)
        self.store.evaluate(self.settings, self.now)
        self.assertEqual(self.incident()["id"], first_id)
        self.assertEqual(self.incident()["count"], 5)

    def test_modes_and_workflow_scope(self):
        self.settings = dataclasses.replace(self.settings, only=frozenset({"wf"}))
        self.add(10, mode="manual")
        self.add(10, workflow="other")
        self.store.evaluate(self.settings, self.now)
        self.assertIsNone(self.incident())

    def test_changed_mode_policy_filters_previously_stored_runs(self):
        self.settings = dataclasses.replace(self.settings, excluded_modes=frozenset())
        self.add(5, mode="manual")
        filtered = dataclasses.replace(self.settings, excluded_modes=frozenset({"manual"}))
        self.store.evaluate(filtered, self.now)
        self.assertIsNone(self.incident())

    def test_per_workflow_override(self):
        self.settings = dataclasses.replace(self.settings, overrides={"wf": {"warning": 6, "disable": 8}})
        self.add(5)
        self.store.evaluate(self.settings, self.now)
        self.assertIsNone(self.incident())

    def test_quiet_period_rearms_without_reenabling(self):
        self.add(5)
        self.store.evaluate(self.settings, self.now)
        old_id = self.incident()["id"]
        self.store.evaluate(self.settings, self.now + 301)
        self.assertIsNotNone(self.incident()["closed_at"])
        self.now += 302
        self.add(3, prefix="new")
        self.store.evaluate(self.settings, self.now)
        self.assertNotEqual(self.incident()["id"], old_id)

    def test_pending_action_is_durable_until_verified(self):
        enforcing = dataclasses.replace(self.settings, enforce=True)
        self.add(5)
        self.store.evaluate(enforcing, self.now)
        self.store.evaluate(enforcing, self.now + 1000)
        self.assertEqual(self.incident()["action"], "pending")
        self.assertIsNone(self.incident()["closed_at"])

    def test_state_cannot_be_reused_for_another_instance(self):
        with self.assertRaises(ValueError):
            g.Store(self.settings.state_path, "https://another.test.invalid")

    def test_single_instance_lock(self):
        with g.instance_lock(self.settings.state_path):
            with self.assertRaises(ValueError):
                with g.instance_lock(self.settings.state_path):
                    pass

    def test_publication_state_is_checked_explicitly(self):
        self.assertFalse(g.N8nClient.published({"activeVersionId": None, "active": True}))
        self.assertTrue(g.N8nClient.published({"active": True}))
        with self.assertRaises(ValueError):
            g.N8nClient.published({})

    def test_rejects_timestamp_without_timezone(self):
        with self.assertRaises(ValueError):
            g.timestamp("2026-10-19T12:00:00")



if __name__ == "__main__":
    unittest.main()
