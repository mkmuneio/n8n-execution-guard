"""Containment and Jira behavior against isolated loopback services."""
import contextlib
import dataclasses
import http.server
import io
import json
import logging
from pathlib import Path
import re
import tempfile
import threading
import time
import unittest
from unittest import mock
import urllib.parse

import n8n_guard as g
from config_helpers import write_config


class FakeApi:
    def __init__(self):
        self.active = True
        self.unpublishes = 0
        self.requests = []
        self.ambiguous_unpublish = False
        self.jira_issues = []
        self.jira_creates = 0
        self.jira_create_bodies = []
        self.jira_updates = []
        self.jira_searches = []
        self.jira_comments = {}
        self.jira_comment_creates = 0
        self.ambiguous_comment = False
        self.ambiguous_jira = False
        self.jira_visible = True
        self.required_custom_field = None
        self.jira_permissions = {key: {"havePermission": True} for key in
                                 ("BROWSE_PROJECTS", "CREATE_ISSUES", "EDIT_ISSUES", "ADD_COMMENTS")}
        self.jira_authorizations = []

    def handler(self):
        api = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def reply(self, status, body):
                encoded = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def do_GET(self):
                api.requests.append(("GET", self.path))
                if self.path.startswith("/rest/api/"):
                    api.jira_authorizations.append(self.headers.get("Authorization"))
                    path = urllib.parse.urlsplit(self.path).path
                    if path.endswith("/myself"):
                        return self.reply(200, {"name": "guard-service"})
                    if "/project/" in path:
                        return self.reply(200, {"key": path.rsplit("/", 1)[1], "issueTypes": [{"name": "Task"}]})
                    if path.endswith("/mypermissions"):
                        return self.reply(200, {"permissions": api.jira_permissions})
                    if path.endswith("/comment"):
                        key = path.split("/")[-2]
                        query = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                        start = int(query.get("startAt", ["0"])[0])
                        count = int(query.get("maxResults", ["100"])[0])
                        comments = api.jira_comments.get(key, [])
                        return self.reply(200, {"comments": comments[start:start + count], "total": len(comments)})
                    if re.fullmatch(r"/rest/api/[23]/issue/OPS-[0-9]+", path):
                        key = path.rsplit("/", 1)[1]
                        issue = next((row for row in api.jira_issues if row["key"] == key), None)
                        return self.reply(200, issue) if issue else self.reply(404, {})
                if self.path.startswith("/api/v1/"):
                    if self.headers.get("X-N8N-API-KEY") != "test-secret":
                        return self.reply(401, {"message": "denied"})
                    if self.path.startswith("/api/v1/workflows?"):
                        return self.reply(200, {"data": [{"id": "wf"}]})
                    if self.path == "/api/v1/workflows/wf":
                        return self.reply(200, {"id": "wf", "name": "Test workflow",
                                                "activeVersionId": "v1" if api.active else None})
                self.reply(404, {})

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
                api.requests.append(("POST", self.path))
                if self.path in {"/rest/api/2/search", "/rest/api/3/search/jql"}:
                    api.jira_searches.append(body)
                    label = re.search(r'labels = "([^"]+)"', body["jql"]).group(1)
                    matches = [issue for issue in api.jira_issues if label in issue["fields"]["labels"]]
                    if "statusCategory != Done" in body["jql"]:
                        matches = [issue for issue in matches if
                                   issue["fields"]["status"]["statusCategory"]["key"] != "done"]
                    matches = matches if api.jira_visible else []
                    if self.path == "/rest/api/3/search/jql":
                        if "startAt" in body:
                            return self.reply(400, {})
                        start = int(body.get("nextPageToken", "0"))
                        end = start + body["maxResults"]
                        page = {"issues": matches[start:end], "isLast": end >= len(matches)}
                        if not page["isLast"]:
                            page["nextPageToken"] = str(end)
                        return self.reply(200, page)
                    start = body["startAt"]
                    return self.reply(200, {"issues": matches[start:start + body["maxResults"]], "total": len(matches)})
                if re.fullmatch(r"/rest/api/[23]/issue/OPS-[0-9]+/comment", self.path):
                    api.jira_comment_creates += 1
                    key = self.path.split("/")[-2]
                    comment = {"id": str(api.jira_comment_creates), "body": body["body"]}
                    api.jira_comments.setdefault(key, []).append(comment)
                    return self.reply(500 if api.ambiguous_comment else 201, comment)
                if self.path == "/api/v1/workflows/wf/unpublish":
                    if self.headers.get("X-N8N-API-KEY") != "test-secret":
                        return self.reply(403, {})
                    api.active = False
                    api.unpublishes += 1
                    return self.reply(500 if api.ambiguous_unpublish else 200, {})
                if self.path in {"/rest/api/2/issue", "/rest/api/3/issue"}:
                    if api.required_custom_field and api.required_custom_field not in body["fields"]:
                        return self.reply(400, {})
                    api.jira_creates += 1
                    api.jira_create_bodies.append(body)
                    key = f"OPS-{api.jira_creates}"
                    fields = json.loads(json.dumps(body["fields"]))
                    fields["status"] = {"statusCategory": {"key": "new"}}
                    api.jira_issues.append({"key": key, "fields": fields})
                    return self.reply(500 if api.ambiguous_jira else 201, {"key": key})
                self.reply(404, {})

            def do_PUT(self):
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
                api.jira_updates.append(body)
                key = self.path.rsplit("/", 1)[1]
                for issue in api.jira_issues:
                    if issue["key"] == key:
                        issue["fields"].update(body["fields"])
                self.reply(204, {})

        return Handler


@contextlib.contextmanager
def server():
    api = FakeApi()
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), api.handler())
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield api, f"http://127.0.0.1:{httpd.server_port}"
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join()


class ApiTests(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()
        logging.disable(logging.NOTSET)

    def guard(self, base, *, enforce=True):
        settings = g.Settings(base_url=base, state_path=self.root / "guard.sqlite3",
                              default_policy=g.Policy(3, 5, 300), enforce=enforce, jira_enabled=False,
                              jira=self.jira_settings(base))
        store = g.Store(settings.state_path, base)
        self.addCleanup(store.close)
        return g.Guard(settings, store, g.N8nClient(settings, "test-secret"))

    def observe(self, guard, count, *, prefix="", workflow="wf"):
        now = time.time()
        guard.store.ingest([g.Observation(prefix + str(i), workflow, now, now, "trigger")
                            for i in range(count)], guard.settings, now)
        guard.store.evaluate(guard.settings, now)

    def token_file(self, name="token", value="test-secret"):
        path = self.root / name
        path.write_text(value + "\n")
        path.chmod(0o600)
        return path

    def jira_settings(self, base):
        return g.JiraSettings(base_url=base, project_key="OPS",
                              token_file=self.token_file("jira-token"))

    def jira(self, base):
        return mock.patch.object(self, "jira_config", self.jira_settings(base), create=True)

    def jira_client(self):
        return g.JiraClient(self.jira_config)

    def deliver_all(self, guard, jira):
        for _ in range(20):
            due = guard.store.pending_notifications(float("inf"))
            if not due:
                return
            for incident in due:
                jira.deliver(guard.store, incident, guard.settings)
        self.fail("Notification queue did not drain")

    def test_threshold_disables_and_verifies_without_listing_executions(self):
        with server() as (api, base):
            guard = self.guard(base)
            self.observe(guard, 5)
            guard.contain(time.time())
            self.assertEqual(api.unpublishes, 1)
            self.assertFalse(api.active)
            self.assertTrue(all("/executions" not in path for _, path in api.requests))
            self.assertEqual(guard.store.db.execute("SELECT action FROM incidents").fetchone()[0], "verified")

    def test_ambiguous_unpublish_is_verified_without_duplicate_post(self):
        with server() as (api, base):
            guard = self.guard(base)
            api.ambiguous_unpublish = True
            self.observe(guard, 5)
            guard.contain(time.time())
            guard.contain(time.time())
            self.assertEqual(api.unpublishes, 1)

    def test_republished_workflow_with_fresh_starts_is_contained_again(self):
        with server() as (api, base):
            guard = self.guard(base)
            self.observe(guard, 5)
            guard.contain(time.time())
            api.active = True
            self.observe(guard, 5, prefix="new")
            guard.contain(time.time())
            self.assertEqual(api.unpublishes, 2)

    def test_failed_containment_is_reported_and_recovers_after_retry(self):
        with server() as (api, base):
            guard = self.guard(base)
            self.observe(guard, 5)
            with mock.patch.object(guard.client, "workflow", side_effect=g.ApiError("n8n", 403)):
                guard.contain(time.time())
            guard.tick(collection_ok=True)
            self.assertIn("containment_retrying", g.health_snapshot(guard.settings, guard.store.db, time.time())["issues"])
            guard.contain(time.time() + guard.settings.action_retry_seconds + 1)
            self.assertTrue(g.health_snapshot(guard.settings, guard.store.db, time.time())["healthy"])
            self.assertEqual(api.unpublishes, 1)

    def test_dry_run_threshold_makes_no_api_request(self):
        with server() as (api, base):
            guard = self.guard(base, enforce=False)
            self.observe(guard, 5)
            guard.contain(time.time())
            self.assertEqual(api.requests, [])

    def test_cli_api_check_reads_key_from_protected_file(self):
        with server() as (_, base):
            with mock.patch.object(g, "DEFAULT_CONFIG_PATH", write_config(self.root / "config.json", base_url=base)):
                self.assertEqual(g.main(["--check-api", "--api-key-file", str(self.token_file())]), 0)

    def test_invalid_key_error_excludes_key_and_response_body(self):
        with server() as (_, base):
            with self.assertRaises(g.ApiError) as caught:
                g.N8nClient(g.Settings(base_url=base), "wrong-secret").workflow("wf")
            self.assertEqual(caught.exception.status, 401)
            self.assertNotIn("secret", str(caught.exception))
            self.assertNotIn("denied", str(caught.exception))

    def test_jira_warning_and_disable_use_separate_issues(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base)
            jira = self.jira_client()
            self.observe(guard, 3)
            self.deliver_all(guard, jira)
            created = api.jira_create_bodies[0]["fields"]
            self.assertEqual(created["project"], {"key": "OPS"})
            self.assertEqual(created["issuetype"], {"name": "Task"})
            self.assertIn("[WARNING]", created["summary"])
            self.assertEqual(created["labels"], ["n8n-execution-guard"])
            self.assertEqual(set(created), {"project", "issuetype", "summary", "description", "labels"})
            incident = guard.store.db.execute("SELECT * FROM incidents").fetchone()
            self.assertNotIn(incident["id"], created["description"])
            self.assertNotIn("Workflow: ", created["description"])
            self.assertIn("Workflow URL: ", created["description"])
            self.observe(guard, 5)
            self.deliver_all(guard, jira)
            self.assertEqual(api.jira_creates, 1)
            guard.contain(time.time())
            self.deliver_all(guard, jira)
            self.assertEqual(api.jira_creates, 2)
            self.assertEqual(api.jira_comment_creates, 0)
            self.assertIn("[WARNING]", api.jira_issues[0]["fields"]["summary"])
            self.assertIn("[DISABLED]", api.jira_issues[1]["fields"]["summary"])
            self.assertEqual(api.jira_issues[1]["fields"]["labels"], ["n8n-execution-guard"])
            self.assertEqual(api.jira_issues[0]["fields"]["description"], created["description"])
            self.assertTrue(all("statusCategory != Done" in row["jql"] for row in api.jira_searches))

    def test_warning_and_disabled_summaries_both_use_workflow_name(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base)
            now = time.time()
            observations = [g.Observation.from_event({"eventName": "n8n.workflow.started", "ts": g.iso(now - 1),
                "payload": {"executionId": str(i), "workflowId": "wf", "workflowName": "Test workflow",
                            "mode": "trigger"}}, now) for i in range(5)]
            guard.store.ingest(observations, guard.settings, now)
            guard.store.evaluate(guard.settings, now)
            guard.contain(time.time())
            self.deliver_all(guard, self.jira_client())
            self.assertEqual(api.jira_creates, 2)
            self.assertTrue(all(issue["fields"]["summary"].endswith(": Test workflow") for issue in api.jira_issues))

    def test_observation_threshold_never_claims_workflow_was_disabled(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base, enforce=False)
            self.observe(guard, 5)
            self.deliver_all(guard, self.jira_client())
            self.assertEqual(api.jira_creates, 1)
            self.assertIn("[WARNING]", api.jira_create_bodies[0]["fields"]["summary"])
            self.assertEqual(api.unpublishes, 0)

    def test_restart_skips_stale_pending_action_and_rearms_on_a_fresh_breach(self):
        with server() as (api, base):
            guard = self.guard(base)
            self.observe(guard, 5)
            later = time.time() + guard.settings.default_policy.window_seconds + 1
            with contextlib.closing(g.Store(guard.settings.state_path, base)) as store:
                restarted = g.Guard(guard.settings, store, guard.client)
                store.evaluate(guard.settings, later)
                restarted.contain(later)
                self.assertEqual(api.requests, [])
                self.assertEqual(store.db.execute("SELECT action FROM incidents").fetchone()[0], "none")
                store.ingest([g.Observation(f"new-{i}", "wf", later, later, "trigger") for i in range(5)],
                             guard.settings, later)
                store.evaluate(guard.settings, later)
                restarted.contain(later)
            self.assertEqual(api.unpublishes, 1)

    def test_containment_failure_updates_ticket_once_then_recovers_to_disabled(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base)
            jira = self.jira_client()
            self.observe(guard, 5)
            self.deliver_all(guard, jira)
            with mock.patch.object(guard.client, "workflow", side_effect=g.ApiError("n8n", 403)):
                guard.contain(time.time())
                self.deliver_all(guard, jira)
                guard.contain(time.time() + guard.settings.action_retry_seconds + 1)
                self.deliver_all(guard, jira)
            self.assertEqual(api.jira_creates, 1)
            self.assertEqual(api.jira_comment_creates, 0)
            guard.contain(time.time() + 2 * guard.settings.action_retry_seconds + 2)
            self.deliver_all(guard, jira)
            self.assertEqual(api.jira_creates, 2)
            self.assertIn("[DISABLED]", api.jira_issues[1]["fields"]["summary"])

    def test_cli_jira_check_uses_token_file_and_only_reads(self):
        token = self.token_file("explicit-jira-token")
        with server() as (api, base), mock.patch.object(g, "DEFAULT_CONFIG_PATH", write_config(self.root / "config.json", jira_url=base, jira_enabled=True)):
            result = g.main(["--jira-token-file", str(token), "--check-jira"])
            self.assertEqual(result, 0)
            self.assertEqual(api.jira_authorizations, ["Bearer test-secret"] * 3)
            self.assertTrue(all(method == "GET" for method, _ in api.requests))
            self.assertTrue(any("projectKey=OPS" in path for _, path in api.requests))
            self.assertEqual(api.jira_creates, 0)

    def test_cli_jira_check_rejects_missing_project_permissions(self):
        token = self.token_file("jira-token")
        with server() as (api, base), mock.patch.object(g, "DEFAULT_CONFIG_PATH", write_config(self.root / "config.json", jira_url=base, jira_enabled=True)):
            api.jira_permissions["EDIT_ISSUES"]["havePermission"] = False
            self.assertEqual(g.main(["--jira-token-file", str(token), "--check-jira"]), 1)
            self.assertEqual(api.jira_creates, 0)

    def test_cli_jira_check_accepts_data_center_permission_names(self):
        token = self.token_file("jira-token")
        with server() as (api, base), mock.patch.object(g, "DEFAULT_CONFIG_PATH", write_config(self.root / "config.json", jira_url=base, jira_enabled=True)):
            api.jira_permissions = {key: {"havePermission": True} for key in
                                    ("BROWSE", "CREATE_ISSUE", "EDIT_ISSUE", "COMMENT_ISSUE")}
            self.assertEqual(g.main(["--jira-token-file", str(token), "--check-jira"]), 0)
            self.assertFalse(any("permissions=" in path for _, path in api.requests))
            api.jira_permissions["EDIT_ISSUE"]["havePermission"] = False
            self.assertEqual(g.main(["--jira-token-file", str(token), "--check-jira"]), 1)

    def test_ambiguous_jira_create_is_reconciled_without_duplicate(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base, enforce=False)
            self.observe(guard, 3)
            jira = self.jira_client()
            incident = guard.store.db.execute("SELECT * FROM incidents").fetchone()
            api.ambiguous_jira = True
            with self.assertRaises(g.ApiError):
                jira.deliver(guard.store, incident, guard.settings)
            incident = guard.store.db.execute("SELECT * FROM incidents").fetchone()
            api.jira_visible = False
            with self.assertRaisesRegex(ValueError, "unresolved"):
                jira.deliver(guard.store, incident, guard.settings)
            api.jira_visible = True
            jira.deliver(guard.store, incident, guard.settings)
            self.assertEqual(api.jira_creates, 1)

    def test_later_incident_for_same_workflow_comments_on_existing_open_ticket(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base, enforce=False)
            self.observe(guard, 3)
            jira = self.jira_client()
            first = guard.store.db.execute("SELECT * FROM incidents").fetchone()
            jira.deliver(guard.store, first, guard.settings)
            original_description = api.jira_issues[0]["fields"]["description"]
            with guard.store.db:
                guard.store.db.execute("UPDATE incidents SET closed_at=? WHERE id=?", (time.time(), first["id"]))
                guard.store.db.execute("DELETE FROM observations")
            self.observe(guard, 3, prefix="second")
            second = guard.store.db.execute("SELECT * FROM incidents WHERE closed_at IS NULL").fetchone()
            self.assertNotEqual(first["id"], second["id"])
            jira.deliver(guard.store, second, guard.settings)
            self.assertEqual(api.jira_creates, 1)
            self.assertEqual(api.jira_comment_creates, 1)
            self.assertNotIn(second["id"], api.jira_comments["OPS-1"][0]["body"])
            self.assertIn("Guard status: WARNING", api.jira_comments["OPS-1"][0]["body"])
            self.assertEqual(api.jira_issues[0]["fields"]["description"], original_description)

    def test_known_issue_is_reused_when_search_index_lags(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base)
            jira = self.jira_client()
            self.observe(guard, 5)
            guard.contain(time.time())
            self.deliver_all(guard, jira)
            self.assertEqual(api.jira_creates, 2)
            api.active = True
            self.observe(guard, 5, prefix="again")
            guard.contain(time.time())
            api.jira_visible = False
            self.deliver_all(guard, jira)
            self.assertEqual(api.jira_creates, 2)
            self.assertEqual(api.jira_comment_creates, 2)
            self.assertIn("[WARNING]", api.jira_issues[0]["fields"]["summary"])
            self.assertIn("[DISABLED]", api.jira_issues[1]["fields"]["summary"])

    def test_rejected_queued_create_gets_current_custom_fields_on_retry(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base, enforce=False)
            jira = self.jira_client()
            api.required_custom_field = "customfield_12345"
            guard.settings = dataclasses.replace(guard.settings, jira=dataclasses.replace(
                guard.settings.jira, custom_fields={"customfield_23456": "legacy"}))
            self.observe(guard, 3)
            incident = guard.store.db.execute("SELECT * FROM incidents").fetchone()
            with self.assertRaises(g.ApiError) as caught:
                jira.deliver(guard.store, incident, guard.settings)
            self.assertEqual(caught.exception.status, 400)
            self.assertEqual(guard.store.db.execute("SELECT attempted FROM jira_deliveries").fetchone()[0], 0)
            jira.config = dataclasses.replace(jira.config, custom_fields={"customfield_12345": {"value": "Automation"}})
            jira.deliver(guard.store, incident, guard.settings)
            self.assertEqual(api.jira_creates, 1)
            fields = api.jira_create_bodies[0]["fields"]
            self.assertEqual(fields["customfield_12345"], {"value": "Automation"})
            self.assertNotIn("customfield_23456", fields)

    def test_done_ticket_is_not_reused_for_disable_notification(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base)
            jira = self.jira_client()
            self.observe(guard, 5)
            guard.contain(time.time())
            self.deliver_all(guard, jira)
            api.jira_issues[1]["fields"]["status"]["statusCategory"]["key"] = "done"
            api.active = True
            self.observe(guard, 5, prefix="again")
            guard.contain(time.time())
            self.deliver_all(guard, jira)
            self.assertEqual(api.jira_creates, 3)
            self.assertIn("[DISABLED]", api.jira_issues[2]["fields"]["summary"])
            self.assertNotIn("OPS-2", api.jira_comments)

    def test_different_workflows_have_separate_tickets_and_instances(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base, enforce=False)
            jira = self.jira_client()
            self.observe(guard, 3)
            self.deliver_all(guard, jira)
            self.observe(guard, 3, prefix="other-", workflow="other")
            self.deliver_all(guard, jira)
            self.assertEqual(api.jira_creates, 2)
            original = api.jira_issues[0]["fields"]
            self.assertTrue(jira.matches_workflow(original, guard.settings, "wf", "warning"))
            self.assertFalse(jira.matches_workflow(original, guard.settings, "other", "warning"))
            another = dataclasses.replace(guard.settings, base_url="https://another.n8n.test.invalid")
            self.assertFalse(jira.matches_workflow(original, another, "wf", "warning"))
            self.assertTrue(all(row["fields"]["labels"] == ["n8n-execution-guard"] for row in api.jira_issues))

    def test_ambiguous_comment_reconciles_after_restart_without_duplicate(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base, enforce=False)
            jira = self.jira_client()
            self.observe(guard, 3)
            self.deliver_all(guard, jira)
            with guard.store.db:
                guard.store.db.execute("UPDATE incidents SET closed_at=?", (time.time(),))
                guard.store.db.execute("DELETE FROM observations")
            api.jira_comments["OPS-1"] = [{"id": "old", "body": "Investigation note"}]
            self.observe(guard, 3, prefix="again")
            notice = guard.store.db.execute("SELECT * FROM incidents WHERE closed_at IS NULL").fetchone()
            api.ambiguous_comment = True
            with self.assertRaises(g.ApiError):
                jira.deliver(guard.store, notice, guard.settings)
            restored = g.Store(guard.settings.state_path, base)
            try:
                with mock.patch.object(self, "jira_config", dataclasses.replace(self.jira_config, comment_page_size=1)):
                    self.jira_client().deliver(restored, restored.db.execute("SELECT * FROM incidents WHERE closed_at IS NULL").fetchone(), guard.settings)
                self.assertEqual(api.jira_comment_creates, 1)
                self.assertEqual(api.jira_creates, 1)
            finally:
                restored.close()

    def test_unresolved_comment_is_not_blindly_posted_again(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base, enforce=False)
            jira = self.jira_client()
            self.observe(guard, 3)
            self.deliver_all(guard, jira)
            with guard.store.db:
                guard.store.db.execute("UPDATE incidents SET closed_at=?", (time.time(),))
                guard.store.db.execute("DELETE FROM observations")
            self.observe(guard, 3, prefix="again")
            notice = guard.store.db.execute("SELECT * FROM incidents WHERE closed_at IS NULL").fetchone()
            api.ambiguous_comment = True
            with self.assertRaises(g.ApiError):
                jira.deliver(guard.store, notice, guard.settings)
            api.jira_comments["OPS-1"].clear()
            with self.assertRaisesRegex(ValueError, "comment outcome unresolved"):
                jira.deliver(guard.store, notice, guard.settings)
            self.assertEqual(api.jira_comment_creates, 1)

    def test_completed_notification_cannot_be_sent_twice(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base, enforce=False)
            self.observe(guard, 3)
            notice = guard.store.db.execute("SELECT * FROM incidents").fetchone()
            jira = self.jira_client()
            jira.deliver(guard.store, notice, guard.settings)
            jira.deliver(guard.store, notice, guard.settings)
            self.assertEqual(api.jira_creates, 1)
            self.assertEqual(api.jira_comment_creates, 0)

    def test_idle_polls_quiet_cleanup_and_restart_send_no_more_jira_notices(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base)
            jira = self.jira_client()
            self.observe(guard, 5)
            guard.contain(time.time())
            self.deliver_all(guard, jira)
            request_count = len(api.requests)
            for _ in range(20):
                guard.store.evaluate(guard.settings, time.time())
                guard.contain(time.time())
                self.deliver_all(guard, jira)
            guard.store.evaluate(guard.settings, time.time() + 1000)
            self.deliver_all(guard, jira)
            restored = g.Store(guard.settings.state_path, base)
            try:
                restarted = g.Guard(guard.settings, restored, guard.client)
                restored.evaluate(guard.settings, time.time() + 1001)
                restarted.contain(time.time() + 1001)
                self.deliver_all(restarted, jira)
            finally:
                restored.close()
            self.assertEqual(api.jira_creates, 2)
            self.assertEqual(api.jira_comment_creates, 0)
            self.assertEqual(len(api.requests), request_count)

    def test_reenabled_workflow_needs_fresh_threshold_and_comments_once_per_event(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base)
            jira = self.jira_client()
            self.observe(guard, 5)
            guard.contain(time.time())
            self.deliver_all(guard, jira)
            api.active = True
            self.observe(guard, 4, prefix="again")
            guard.contain(time.time())
            self.deliver_all(guard, jira)
            self.assertEqual(api.unpublishes, 1)
            self.assertEqual(len(api.jira_comments["OPS-1"]), 1)
            self.assertNotIn("OPS-2", api.jira_comments)
            self.observe(guard, 1, prefix="last")
            guard.contain(time.time())
            self.deliver_all(guard, jira)
            for _ in range(10):
                guard.store.evaluate(guard.settings, time.time())
                guard.contain(time.time())
                self.deliver_all(guard, jira)
            self.assertEqual(api.unpublishes, 2)
            self.assertEqual(api.jira_creates, 2)
            self.assertEqual(len(api.jira_comments["OPS-2"]), 1)
            for comments in api.jira_comments.values():
                for comment in comments:
                    self.assertNotIn("Incident: ", comment["body"])
                    self.assertNotIn("Workflow: ", comment["body"])
                    self.assertNotIn("Guard notification: ", comment["body"])
            self.assertTrue(all(issue["fields"]["labels"] == ["n8n-execution-guard"] for issue in api.jira_issues))

    def test_already_inactive_workflow_never_adds_disabled_ticket_comment(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base)
            jira = self.jira_client()
            self.observe(guard, 5)
            guard.contain(time.time())
            self.deliver_all(guard, jira)
            self.observe(guard, 5, prefix="queued-tail")
            guard.contain(time.time())
            self.deliver_all(guard, jira)
            self.assertEqual(api.unpublishes, 1)
            self.assertEqual(api.jira_creates, 2)
            self.assertNotIn("OPS-2", api.jira_comments)
            self.assertEqual(guard.store.db.execute(
                "SELECT COUNT(*) FROM incidents WHERE action='already_inactive'").fetchone()[0], 1)

    def test_lost_unpublish_readback_is_recovered_once(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base)
            jira = self.jira_client()
            self.observe(guard, 5)
            original = guard.client.workflow
            calls = 0

            def lost_readback(workflow_id):
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise g.ApiError("n8n")
                return original(workflow_id)

            with mock.patch.object(guard.client, "workflow", side_effect=lost_readback):
                guard.contain(time.time())
            self.assertFalse(api.active)
            self.assertEqual(guard.store.db.execute("SELECT disable_attempted FROM incidents").fetchone()[0], 1)
            guard.contain(time.time() + guard.settings.default_policy.window_seconds + 1)
            self.deliver_all(guard, jira)
            guard.contain(time.time() + 2 * guard.settings.action_retry_seconds)
            self.deliver_all(guard, jira)
            self.assertEqual(api.unpublishes, 1)
            self.assertEqual(api.jira_creates, 2)
            self.assertEqual(api.jira_comment_creates, 0)

    def test_warning_polls_and_quiet_period_do_not_add_comments(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base, enforce=False)
            jira = self.jira_client()
            self.observe(guard, 3)
            self.deliver_all(guard, jira)
            for _ in range(10):
                guard.store.evaluate(guard.settings, time.time())
                self.deliver_all(guard, jira)
            guard.store.evaluate(guard.settings, time.time() + 301)
            self.deliver_all(guard, jira)
            self.assertEqual(api.jira_comment_creates, 0)
            self.observe(guard, 3, prefix="new-warning")
            self.deliver_all(guard, jira)
            self.assertEqual(api.jira_creates, 1)
            self.assertEqual(api.jira_comment_creates, 1)

    def test_single_label_search_paginates_and_filters_workflow_url(self):
        with server() as (api, base), self.jira(base):
            guard = self.guard(base, enforce=False)
            jira = self.jira_client()
            self.observe(guard, 3)
            notice = guard.store.db.execute("SELECT * FROM incidents").fetchone()
            fields = jira.fields(notice, guard.settings)
            foreign = json.loads(json.dumps(fields))
            foreign["description"] = foreign["description"].replace("/workflow/wf", "/workflow/other")
            for key, content in (("OPS-99", foreign), ("OPS-98", fields)):
                content.update(labels=["n8n-execution-guard"], status={"statusCategory": {"key": "new"}})
                api.jira_issues.append({"key": key, "fields": content})
            with mock.patch.object(jira, "config", dataclasses.replace(jira.config, search_page_size=1)):
                self.deliver_all(guard, jira)
            self.assertEqual(api.jira_creates, 0)
            self.assertEqual(len(api.jira_comments["OPS-98"]), 1)
            self.assertNotIn("OPS-99", api.jira_comments)
            self.assertEqual([row["startAt"] for row in api.jira_searches], [0, 1])

    def test_jira_cloud_reuses_open_issue_from_next_search_page(self):
        with server() as (api, base):
            guard = self.guard(base, enforce=False)
            config = dataclasses.replace(guard.settings.jira, api_version=3, search_page_size=1)
            guard.settings = dataclasses.replace(guard.settings, jira=config)
            jira = g.JiraClient(config)
            self.observe(guard, 3, workflow="other")
            self.deliver_all(guard, jira)
            self.observe(guard, 3, prefix="target-", workflow="wf")
            self.deliver_all(guard, jira)
            with guard.store.db:
                guard.store.db.execute("UPDATE incidents SET closed_at=?", (time.time(),))
                guard.store.db.execute("DELETE FROM observations")

            api.jira_searches.clear()
            self.observe(guard, 3, prefix="new-", workflow="wf")
            self.deliver_all(guard, jira)

            self.assertEqual(api.jira_creates, 2)
            self.assertEqual(len(api.jira_comments["OPS-2"]), 1)
            self.assertEqual([row.get("nextPageToken") for row in api.jira_searches], [None, "1"])

    def test_http_redirect_is_not_followed(self):
        class Redirect(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                self.send_response(302)
                self.send_header("Location", "https://redirect.test.invalid/")
                self.end_headers()

        httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
        worker = threading.Thread(target=httpd.serve_forever, daemon=True)
        worker.start()
        try:
            client = g.JsonHttp(f"http://127.0.0.1:{httpd.server_port}", {"X-N8N-API-KEY": "test"}, "n8n")
            with self.assertRaises(g.ApiError) as caught:
                client.request("GET", "/")
            self.assertEqual(caught.exception.status, 302)
        finally:
            httpd.shutdown()
            httpd.server_close()
            worker.join()


class CredentialTests(unittest.TestCase):
    def test_missing_enforcement_key_fails_before_creating_state(self):
        with tempfile.TemporaryDirectory() as temp, mock.patch.object(g, "emit") as emit:
            path = Path(temp)
            config = write_config(path / "config.json")
            result = g.main(["--config", str(config), "--enforce", "--only-workflow", "wf",
                             "--once", "--api-key-file", str(path / "missing"),
                             "--state", str(path / "state.sqlite3")])
            self.assertEqual(result, 1)
            self.assertIn(str(path / "missing"), emit.call_args.kwargs["error"])
            self.assertFalse((path / "state.sqlite3").exists())

    def test_permissions_and_invalid_file_contents(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "key"
            path.write_text("private-test-token\n")
            path.chmod(0o644)
            with self.assertRaisesRegex(ValueError, "permissions"):
                g.read_secret(path)
            path.chmod(0o600)
            self.assertEqual(g.read_secret(path), "private-test-token")
            for value in ("", "two tokens", "first\nsecond", "x" * 16385):
                path.write_text(value)
                with self.assertRaises(ValueError) as caught:
                    g.read_secret(path)
                self.assertNotIn("first\nsecond", str(caught.exception))

    def test_removed_input_and_environment_flags_are_rejected(self):
        for flag in ("--mode", "--env-file", "--check-receiver"):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as caught:
                g.main([flag])
            self.assertEqual(caught.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
