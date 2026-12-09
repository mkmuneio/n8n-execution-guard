"""Deployment configuration validation and isolation before external actions."""
import contextlib
import dataclasses
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import n8n_guard as g
from config_helpers import EXAMPLE_CONFIG_PATH, write_config


class ConfigTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = write_config(self.root / "config.json")
        self.data = json.loads(self.path.read_text())

    def save(self):
        self.path.write_text(json.dumps(self.data))
        return g.load_config(self.path).validate()

    def test_example_config_validates_with_no_side_effects_enabled(self):
        settings = g.load_config(EXAMPLE_CONFIG_PATH).validate()
        self.assertEqual(settings.default_policy, g.Policy(10, 20, 300))
        self.assertFalse(settings.jira_enabled)
        self.assertFalse(settings.jira.custom_fields)
        self.assertFalse(settings.enforce)

    def test_relative_paths_are_based_on_config_directory(self):
        settings = self.save()
        self.assertEqual(settings.api_key_file, self.root / "n8n-api-key")
        self.assertEqual(settings.jira.token_file, self.root / "jira-token")
        self.assertEqual(settings.state_path, self.root / "state/guard.sqlite3")

    def test_invalid_configs_fail_before_any_io_to_services_or_state(self):
        original = json.loads(self.path.read_text())
        for key, value in (("unknown", 1), ("enforce", True), ("enforce_all", True), ("jira_enabled", True),
                           ("base_url", "http://remote.invalid"),
                           ("default_policy", {"warning": 20, "disable": 10}),
                           ("default_policy", {"warning": True}),
                           ("default_policy", {"warning": "10"}),
                           ("quiet_seconds", -1), ("health_stale_seconds", float("nan")),
                           ("api_key_file", ""), ("state_path", 123),
                           ("only", "wf"), ("excluded", [False]),
                           ("overrides", {"wf": {"disablee": 20}}),
                           ("docker", {"sources": {}}),
                           ("docker", {"sources": {"worker": "relative"}}),
                           ("files", {"sources": {"other": "/events.log"}}),
                           ("docker", {"endpoint": "tcp://remote:2375"}),
                           ("docker", {"poll_seconds": 0}),
                           ("docker", {"max_chunks": 1.5}),
                           ("docker", {"read_bytes": 17000000}),
                           ("jira", {"enabled": "false"}),
                           ("jira", {"enabled": True}),
                           ("jira", {**original["jira"], "enabled": True, "custom_fields": {"summary": "override"}}),
                           ("jira", {"token": "do-not-log-this"})):
            with self.subTest(key=key, value=value):
                self.data = {**original, key: value}
                self.path.write_text(json.dumps(self.data))
                with mock.patch.object(g.subprocess, "run") as docker, \
                        mock.patch.object(g.JsonHttp, "request") as http, \
                        mock.patch.object(g, "read_secret") as secret, \
                        mock.patch.object(g, "emit") as emit:
                    self.assertEqual(g.main(["--config", str(self.path), "--enforce", "--only-workflow", "wf", "--once"]), 1)
                    docker.assert_not_called()
                    http.assert_not_called()
                    secret.assert_not_called()
                    self.assertNotIn("do-not-log-this", str(emit.call_args))
                self.assertFalse((self.root / "state").exists())

    def test_enforcement_requires_at_least_one_explicitly_allowed_workflow(self):
        for only in ([], ["excluded-workflow"]):
            with self.subTest(only=only):
                self.data.update(only=only, excluded=["excluded-workflow"])
                self.path.write_text(json.dumps(self.data))
                with mock.patch.object(g, "read_secret") as secret, mock.patch.object(g, "emit") as emit:
                    self.assertEqual(g.main(["--config", str(self.path), "--enforce", "--once"]), 1)
                    self.assertIn("Enforcement requires", emit.call_args.kwargs["error"])
                    secret.assert_not_called()
                self.assertFalse((self.root / "state").exists())

    def test_enforce_all_rejects_a_configured_or_cli_allowlist(self):
        for configured, cli in ((["wf"], []), ([], ["--only-workflow", "wf"])):
            with self.subTest(configured=configured, cli=cli):
                self.data["only"] = configured
                self.path.write_text(json.dumps(self.data))
                with mock.patch.object(g, "read_secret") as secret, mock.patch.object(g, "emit") as emit:
                    self.assertEqual(g.main(["--config", str(self.path), "--enforce-all", "--once", *cli]), 1)
                    self.assertIn("requires an empty workflow allowlist", emit.call_args.kwargs["error"])
                    secret.assert_not_called()

    def test_duplicate_keys_and_malformed_json_are_rejected(self):
        for content in ('{"base_url":"one","base_url":"two"}',
                        '{"docker":{"sources":{"worker":"/a","worker":"/b"}}}',
                        '{"base_url":', '[]'):
            self.path.write_text(content)
            with self.assertRaises(ValueError):
                g.load_config(self.path)

    def test_check_config_needs_no_credentials_docker_network_or_state(self):
        self.data["jira"]["enabled"] = True
        self.path.write_text(json.dumps(self.data))
        with mock.patch.object(g, "read_secret") as secret, mock.patch.object(g.subprocess, "run") as docker, \
                mock.patch.object(g.JsonHttp, "request") as http:
            self.assertEqual(g.main(["--config", str(self.path), "--check-config"]), 0)
            secret.assert_not_called()
            docker.assert_not_called()
            http.assert_not_called()
        self.assertFalse((self.root / "state").exists())

    def test_independent_configs_drive_policy_scope_reader_and_jira_fields(self):
        first = self.save()
        self.data.update(base_url="https://second.n8n.invalid", only=["wf"], overrides={"wf": {"disable": 15}})
        self.data["default_policy"].update(warning=5, disable=10)
        self.data["docker"].update(endpoint="unix:///run/second.sock", sources={"second-worker": "/events.log"},
                                   poll_seconds=2, timeout_seconds=3, read_bytes=4096)
        self.data["jira"].update(base_url="https://second.jira.invalid", project_key="OTHER",
                                 custom_fields={"customfield_12345": {"value": "Automation"}})
        second = self.save()
        self.assertEqual(first.policy("wf"), g.Policy(10, 20, 300))
        self.assertEqual(second.policy("wf"), g.Policy(5, 15, 300))
        self.assertTrue(first.accepts("another", "trigger"))
        self.assertFalse(second.accepts("another", "trigger"))
        self.assertNotEqual(first.docker.sources, second.docker.sources)
        reader = g.EventFiles(second.docker.sources, config=second.docker)
        response = mock.Mock(returncode=0, stdout=json.dumps({"cursor": {}, "events": []}))
        with mock.patch.object(g.subprocess, "run", return_value=response) as run:
            reader.snapshot("second-worker", "/events.log", None)
        self.assertEqual(run.call_args.args[0][:5], ["docker", "--host", "unix:///run/second.sock", "exec", "second-worker"])
        self.assertEqual(run.call_args.args[0][-1], "4096")
        self.assertEqual(run.call_args.kwargs["timeout"], 3)
        with contextlib.closing(g.Store(self.root / "second.sqlite3", second.base_url)) as store:
            now = 1800000000.0
            store.ingest([g.Observation(str(i), "wf", now, now, "trigger") for i in range(5)], second, now)
            store.evaluate(second, now)
            fields = json.loads(store.db.execute("SELECT fields FROM jira_deliveries").fetchone()[0])
            self.assertEqual(fields["project"]["key"], "OTHER")
            self.assertEqual(fields["customfield_12345"], {"value": "Automation"})
            self.assertIn("https://second.n8n.invalid/workflow/wf", fields["description"])
            self.assertIn("warning 5; disable 15", fields["description"])

    def test_cli_overrides_are_applied_without_rewriting_config(self):
        before = self.path.read_bytes()
        state = self.root / "override.sqlite3"
        captured = {}
        def check(settings, db, now):
            captured["settings"] = settings
            return {"healthy": True}
        g.sqlite3.connect(state).close()
        with mock.patch.object(g, "health_snapshot", side_effect=check), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(g.main(["--config", str(self.path), "--state", str(state),
                                     "--only-workflow", "wf", "--event-log", "trial=/trial.log",
                                     "--api-key-file", str(self.root / "override-key"),
                                     "--jira-token-file", str(self.root / "override-token"), "--check-health"]), 0)
        settings = captured["settings"]
        self.assertEqual(settings.state_path, state)
        self.assertEqual(settings.only, frozenset({"wf"}))
        self.assertEqual(settings.docker.sources, {"trial": "/trial.log"})
        self.assertEqual(settings.api_key_file, self.root / "override-key")
        self.assertEqual(settings.jira.token_file, self.root / "override-token")
        self.assertEqual(self.path.read_bytes(), before)

    def test_optional_settings_use_valid_defaults(self):
        self.data = {"base_url": "https://n8n.test.invalid", "docker": {"sources": {"worker": "/events.log"}}}
        settings = self.save()
        self.assertEqual(settings.default_policy, g.Policy(10, 20, 300))
        self.assertFalse(settings.jira_enabled)
