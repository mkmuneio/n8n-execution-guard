#!/usr/bin/env python3
"""n8n execution-rate guard for structured event files. Python 3.10+, Linux."""
from __future__ import annotations

import argparse
import base64
import contextlib
import dataclasses
import datetime as dt
import email.utils
import fcntl
import ipaddress
import json
import logging
import math
import os
from pathlib import Path
import re
import signal
import stat
import sqlite3
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid


# Deployment settings are loaded from JSON; secrets remain in protected files.
DEFAULT_CONFIG_PATH = Path(__file__).with_name("config.json")

UTC = dt.timezone.utc
LOG = logging.getLogger("n8n_guard")


def emit(level: int, event: str, **fields) -> None:
    LOG.log(level, json.dumps({"time": iso(time.time()), "event": event, **fields},
                              ensure_ascii=True, allow_nan=False))


def iso(value: float) -> str:
    return dt.datetime.fromtimestamp(value, UTC).isoformat().replace("+00:00", "Z")


def timestamp(value: str) -> float:
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("n8n timestamps must include a timezone")
    return parsed.timestamp()


def clean_workflow_name(value) -> str:
    return " ".join(value.split())[:200] if isinstance(value, str) else ""


@dataclasses.dataclass(frozen=True)
class Policy:
    warning: int = 10
    disable: int = 20
    window_seconds: int = 300

    def validate(self):
        if any(type(v) is not int for v in dataclasses.astuple(self)):
            raise ValueError("Thresholds and window_seconds must be integers")
        if not 0 < self.warning < self.disable or self.window_seconds <= 0:
            raise ValueError("Require 0 < warning < disable and window_seconds > 0")
        return self


@dataclasses.dataclass(frozen=True)
class EventFileSettings:
    input_name = "local-event-files"
    cursor_prefix = "local_event_cursor"
    source_prefix = "local-events:"

    sources: dict[str, str] = dataclasses.field(default_factory=dict)
    poll_seconds: float = 1.0
    read_bytes: int = 256 * 1024
    max_chunks: int = 8
    timeout_seconds: float = 5.0


@dataclasses.dataclass(frozen=True)
class DockerSettings(EventFileSettings):
    input_name = "docker-event-files"
    cursor_prefix = "docker_event_cursor"
    source_prefix = "docker-events:"

    endpoint: str = "unix:///var/run/docker.sock"


@dataclasses.dataclass(frozen=True)
class JiraSettings:
    base_url: str = ""
    project_key: str = ""
    issue_type: str = "Task"
    custom_fields: dict = dataclasses.field(default_factory=dict)
    api_version: int = 2
    auth: str = "bearer"
    email: str = ""
    token_file: Path = Path("jira-token")
    retry_seconds: float = 30.0
    comment_page_size: int = 100
    comment_max_pages: int = 100
    search_page_size: int = 100
    search_max_pages: int = 100

    def validate(self):
        validate_url(self.base_url)
        if self.api_version not in {2, 3} or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", self.project_key):
            raise ValueError("Invalid jira.api_version or jira.project_key")
        if not self.issue_type.strip():
            raise ValueError("jira.issue_type must not be empty")
        if any(not re.fullmatch(r"customfield_[0-9]+", name) for name in self.custom_fields):
            raise ValueError("jira.custom_fields keys must be Jira custom field IDs")
        if self.auth not in {"basic", "bearer"} or (self.auth == "basic" and not self.email.strip()):
            raise ValueError("jira.auth must be bearer, or basic with jira.email configured")
        for name in ("retry_seconds", "comment_page_size", "comment_max_pages", "search_page_size", "search_max_pages"):
            positive(getattr(self, name), "jira." + name)
        if self.comment_page_size > 100 or self.search_page_size > 100:
            raise ValueError("Jira page sizes must be at most 100")
        return self

    def issue_fields(self):
        return {"project": {"key": self.project_key}, "issuetype": {"name": self.issue_type},
                "labels": ["n8n-execution-guard"], **self.custom_fields}


@dataclasses.dataclass(frozen=True)
class Settings:
    base_url: str = ""
    api_key_file: Path = Path("n8n-api-key")
    state_path: Path = Path("state/guard.sqlite3")
    enforce: bool = False
    enforce_all: bool = False
    default_policy: Policy = dataclasses.field(default_factory=Policy)
    overrides: dict[str, dict] = dataclasses.field(default_factory=dict)
    only: frozenset[str] = frozenset()
    excluded: frozenset[str] = frozenset()
    excluded_modes: frozenset[str] = frozenset({"manual", "evaluation"})
    quiet_seconds: int = 300
    jira_enabled: bool = False
    jira: JiraSettings = dataclasses.field(default_factory=JiraSettings)
    files: EventFileSettings = dataclasses.field(default_factory=EventFileSettings)
    docker: DockerSettings = dataclasses.field(default_factory=DockerSettings)
    incident_retention_days: int = 90
    maintenance_seconds: float = 60.0
    maintenance_batch_size: int = 1000
    health_log_seconds: float = 30.0
    health_stale_seconds: float = 60.0
    storage_warning_bytes: int = 512 * 1024 * 1024
    min_free_disk_bytes: int = 256 * 1024 * 1024
    http_timeout_seconds: float = 5.0
    action_retry_seconds: float = 10.0
    collection_overlap_seconds: float = 30.0
    max_clock_skew_seconds: float = 10.0

    def policy(self, workflow_id: str) -> Policy:
        return dataclasses.replace(self.default_policy, **self.overrides.get(workflow_id, {})).validate()

    @property
    def max_window(self) -> int:
        return max([self.default_policy.window_seconds] +
                   [self.policy(w).window_seconds for w in self.overrides])

    def accepts(self, workflow_id: str, mode: str) -> bool:
        return (workflow_id not in self.excluded and mode not in self.excluded_modes
                and (not self.only or workflow_id in self.only))

    @property
    def event_files(self) -> EventFileSettings:
        return self.files if self.files.sources else self.docker

    def validate(self):
        validate_url(self.base_url)
        self.default_policy.validate()
        if self.enforce_all and self.only:
            raise ValueError("--enforce-all requires an empty workflow allowlist")
        if self.enforce and not self.enforce_all and not self.only - self.excluded:
            raise ValueError("Enforcement requires at least one allowed workflow ID in only or --only-workflow")
        for workflow_id, override in self.overrides.items():
            if (not isinstance(workflow_id, str) or not workflow_id.strip() or not isinstance(override, dict)
                    or set(override) - {"warning", "disable", "window_seconds"}):
                raise ValueError("overrides must map workflow IDs to warning, disable or window_seconds")
            self.policy(workflow_id)
        for name in ("incident_retention_days", "maintenance_seconds", "maintenance_batch_size",
                     "health_log_seconds", "health_stale_seconds", "storage_warning_bytes",
                     "http_timeout_seconds", "action_retry_seconds"):
            positive(getattr(self, name), name)
        for name in ("quiet_seconds", "min_free_disk_bytes", "collection_overlap_seconds", "max_clock_skew_seconds"):
            positive(getattr(self, name), name, zero=True)
        if self.files.sources and self.docker.sources:
            raise ValueError("Configure either files.sources or docker.sources")
        for section, reader in (("files", self.files), ("docker", self.docker)):
            for name in ("poll_seconds", "read_bytes", "max_chunks", "timeout_seconds"):
                positive(getattr(reader, name), section + "." + name)
            if reader.read_bytes > 16 * 1024 * 1024:
                raise ValueError(section + ".read_bytes must be at most 16777216")
        if not self.docker.endpoint.startswith("unix:///") or "\x00" in self.docker.endpoint:
            raise ValueError("docker.endpoint must be a local unix:/// socket")
        validate_sources(self.event_files.sources)
        if self.jira_enabled:
            self.jira.validate()
        return self


def positive(value, name, *, zero=False):
    if type(value) not in {int, float} or not math.isfinite(value) or (value < 0 if zero else value <= 0):
        raise ValueError(name + (" must be a finite nonnegative number" if zero else " must be a finite positive number"))


def validate_sources(sources):
    if not isinstance(sources, dict) or not sources:
        raise ValueError("Configure at least one source and event-file path in files.sources or docker.sources")
    for source, path in sources.items():
        if (not isinstance(source, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", source)
                or not isinstance(path, str) or not path.startswith("/") or "\x00" in path):
            raise ValueError("Event-log sources require a source name and absolute path")


def parse_section(defaults, document, root: Path, section="config"):
    """Strict typed JSON parsing; path values are relative to the config file."""
    if not isinstance(document, dict):
        raise ValueError(section + " must be a JSON object")
    allowed = {field.name for field in dataclasses.fields(defaults)}
    if isinstance(defaults, Settings):
        allowed -= {"enforce", "enforce_all", "jira_enabled"}  # Enforcement is an explicit CLI decision.
    if set(document) - allowed:
        raise ValueError(section + " contains unknown keys: " + ", ".join(sorted(set(document) - allowed)))
    values = {}
    for field in dataclasses.fields(defaults):
        name = field.name
        value = document.get(name, getattr(defaults, name))
        expected = getattr(defaults, name)
        location = section + "." + name
        if isinstance(defaults, Settings) and name in {"enforce", "enforce_all", "jira_enabled"}:
            continue
        if dataclasses.is_dataclass(expected):
            values[name] = parse_section(expected, document.get(name, {}), root, location)
        elif isinstance(expected, Path):
            if name in document and (not isinstance(value, str) or not value.strip() or "\x00" in value):
                raise ValueError(location + " must be a nonempty file path")
            path = Path(value)
            values[name] = path if path.is_absolute() else (root / path).resolve()
        elif isinstance(expected, frozenset):
            if name in document and (not isinstance(value, list) or any(
                    not isinstance(item, str) or not item.strip() for item in value)):
                raise ValueError(location + " must be an array of nonempty strings")
            values[name] = frozenset(value)
        elif isinstance(expected, dict):
            if not isinstance(value, dict):
                raise ValueError(location + " must be a JSON object")
            values[name] = value.copy()
        else:
            valid = (type(value) in {int, float} and math.isfinite(value) if type(expected) is float
                     else type(value) is type(expected))
            if not valid:
                raise ValueError(location + " has an invalid type or value")
            values[name] = value
    return dataclasses.replace(defaults, **values)


def load_config(path: Path) -> Settings:
    def unique_keys(pairs):
        document = {}
        for key, value in pairs:
            if key in document:
                raise ValueError("Duplicate config key: " + key)
            document[key] = value
        return document

    with path.open(encoding="utf-8") as handle:
        try:
            document = json.load(handle, object_pairs_hook=unique_keys)
        except json.JSONDecodeError as error:
            raise ValueError(f"Invalid JSON configuration at line {error.lineno}, column {error.colno}") from None
    if not isinstance(document, dict):
        raise ValueError("config must be a JSON object")
    # enabled belongs beside the other Jira options in the operator's config.
    jira = document.get("jira", {})
    if not isinstance(jira, dict):
        raise ValueError("config.jira must be a JSON object")
    enabled = jira.pop("enabled", False)
    if type(enabled) is not bool:
        raise ValueError("jira.enabled must be true or false")
    settings = parse_section(Settings(), document, path.resolve().parent)
    return dataclasses.replace(settings, jira_enabled=enabled)


@dataclasses.dataclass(frozen=True)
class Observation:
    """Execution metadata read from an n8n event file."""
    execution_id: str
    workflow_id: str
    started_at: float
    observed_at: float
    mode: str
    source: str = "docker-events"
    workflow_name: str = ""


    @classmethod
    def from_event(cls, event: dict, now: float):
        # Event-file envelope verified against n8n 2.45.5.
        # Event IDs identify deliveries. Execution IDs identify what we count.
        if not isinstance(event, dict) or not isinstance(event.get("eventName"), str):
            raise ValueError("Expected an n8n eventName envelope")
        if event["eventName"] != "n8n.workflow.started":
            return None
        payload = event.get("payload")
        if not isinstance(payload, dict):
            raise ValueError("Workflow start requires payload; check the n8n event file")
        for field in ("executionId", "workflowId"):
            value = payload.get(field)
            if isinstance(value, bool) or not isinstance(value, (str, int)) or not str(value) or len(str(value)) > 256:
                raise ValueError("Workflow start requires valid executionId and workflowId")
        if not isinstance(event.get("ts"), str):
            raise ValueError("Workflow start requires original ISO timestamp ts")
        try:
            started = timestamp(event["ts"])
        except (ValueError, OverflowError):
            raise ValueError("Workflow start ts must be a timezone-aware ISO timestamp") from None
        mode = "manual" if payload.get("isManual") is True else payload.get("mode")
        if not isinstance(mode, str) or not mode or len(mode) > 64:
            raise ValueError("Workflow start requires mode; verify the n8n event payload")
        return cls(str(payload["executionId"]), str(payload["workflowId"]), started, now, mode,
                   workflow_name=clean_workflow_name(payload.get("workflowName")))


def validate_url(value: str):
    url = urllib.parse.urlsplit(value)
    if not url.hostname or url.username or url.password or url.query or url.fragment:
        raise ValueError("Base URL must have a host and no credentials, query, or fragment")
    local = url.hostname == "localhost"
    with contextlib.suppress(ValueError):
        local = local or ipaddress.ip_address(url.hostname).is_loopback
    if url.scheme != "https" and not (url.scheme == "http" and local):
        raise ValueError("Use HTTPS except for loopback localhost connections")


class ApiError(Exception):
    """Deliberately excludes response bodies, URLs, and request credentials."""
    def __init__(self, service: str, status: int | None = None, retry_after: float = 0):
        self.status, self.retry_after = status, retry_after
        super().__init__(f"{service}: HTTP {status}" if status else f"{service}: transport/response error")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None                   # Never forward an API key to another origin.


class JsonHttp:
    def __init__(self, base_url: str, headers: dict, service: str, timeout: float = 5.0):
        validate_url(base_url)
        self.base = base_url.rstrip("/")
        self.headers = {"Accept": "application/json", "User-Agent": "n8n-execution-guard/1", **headers}
        self.service, self.timeout = service, timeout
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def request(self, method: str, path: str, *, params=None, body=None):
        url = self.base + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        data = None if body is None else json.dumps(body).encode()
        headers = dict(self.headers)
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                raw = response.read(16 * 1024 * 1024 + 1)
                if len(raw) > 16 * 1024 * 1024:
                    raise ValueError("Response too large")
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as error:
            retry = 0.0
            value = error.headers.get("Retry-After", "0")
            with contextlib.suppress(ValueError):
                retry = min(max(float(value), 0), 3600)
            if not retry:
                with contextlib.suppress(ValueError, TypeError, OverflowError):
                    retry = min(max(email.utils.parsedate_to_datetime(value).timestamp() - time.time(), 0), 3600)
            status = error.code
            error.close()
            raise ApiError(self.service, status, retry) from None
        except (OSError, ValueError, urllib.error.URLError):
            raise ApiError(self.service) from None


class N8nClient:
    def __init__(self, settings: Settings, key: str):
        self.settings = settings
        self.http = JsonHttp(settings.base_url, {"X-N8N-API-KEY": key}, "n8n", settings.http_timeout_seconds)


    def workflow(self, workflow_id: str):
        result = self.http.request("GET", "/api/v1/workflows/" + urllib.parse.quote(workflow_id, safe=""))
        if not isinstance(result, dict) or str(result.get("id")) != workflow_id:
            raise ValueError("Workflow response has an unexpected identity")
        return result

    @staticmethod
    def published(workflow: dict) -> bool:
        if "activeVersionId" in workflow:
            return workflow["activeVersionId"] is not None
        if type(workflow.get("active")) is bool:
            return workflow["active"]
        raise ValueError("Workflow publication state missing; cannot verify containment")

    def disable(self, workflow_id: str):
        path = "/api/v1/workflows/" + urllib.parse.quote(workflow_id, safe="")
        self.http.request("POST", path + "/unpublish")


class Store:
    def __init__(self, path: Path, instance: str, *, initialize=True):
        self.db = sqlite3.connect(path, timeout=10 if initialize else 2)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA foreign_keys=ON")
        if not initialize:
            return
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
          CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS observations (
            execution_id TEXT PRIMARY KEY, workflow_id TEXT NOT NULL,
            started_at REAL NOT NULL, observed_at REAL NOT NULL, mode TEXT NOT NULL, source TEXT NOT NULL,
            workflow_name TEXT NOT NULL DEFAULT '');
          CREATE INDEX IF NOT EXISTS obs_window ON observations(workflow_id, started_at);
          CREATE INDEX IF NOT EXISTS obs_expiry ON observations(started_at);
          CREATE TABLE IF NOT EXISTS incidents (
            id TEXT PRIMARY KEY, workflow_id TEXT NOT NULL, workflow_name TEXT NOT NULL,
            opened_at REAL NOT NULL, last_above REAL NOT NULL, closed_at REAL,
            severity TEXT NOT NULL, count INTEGER NOT NULL, peak INTEGER NOT NULL,
            window_seconds INTEGER NOT NULL, warning INTEGER NOT NULL, disable INTEGER NOT NULL,
            action TEXT NOT NULL, verified_at REAL, next_action REAL NOT NULL DEFAULT 0,
            version INTEGER NOT NULL DEFAULT 1, notified_version INTEGER NOT NULL DEFAULT 0,
            jira_key TEXT, create_attempted INTEGER NOT NULL DEFAULT 0,
            next_notification REAL NOT NULL DEFAULT 0,
            notification_required INTEGER NOT NULL DEFAULT 0,
            disable_attempted INTEGER NOT NULL DEFAULT 0);
          CREATE UNIQUE INDEX IF NOT EXISTS one_open_incident
            ON incidents(workflow_id) WHERE closed_at IS NULL;
          CREATE INDEX IF NOT EXISTS incident_expiry ON incidents(closed_at);
          CREATE INDEX IF NOT EXISTS incident_verified ON incidents(workflow_id,verified_at);
          CREATE TABLE IF NOT EXISTS jira_deliveries (
            incident_id TEXT NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
            version INTEGER NOT NULL, operation TEXT NOT NULL, issue_key TEXT,
            marker TEXT NOT NULL UNIQUE, fields TEXT NOT NULL,
            attempted INTEGER NOT NULL DEFAULT 0, completed INTEGER NOT NULL DEFAULT 0,
            ticket_kind TEXT,
            PRIMARY KEY(incident_id, version));
        """)
        observation_columns = {row[1] for row in self.db.execute("PRAGMA table_info(observations)")}
        if "workflow_name" not in observation_columns:
            with self.db:
                self.db.execute("ALTER TABLE observations ADD COLUMN workflow_name TEXT NOT NULL DEFAULT ''")
        # Existing databases may contain an undelivered Jira outbox. Preserve it
        # conservatively; new incidents record whether notification was required.
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(incidents)")}
        if "notification_required" not in columns:
            with self.db:
                self.db.execute("ALTER TABLE incidents ADD COLUMN notification_required INTEGER NOT NULL DEFAULT 1")
        if "disable_attempted" not in columns:
            with self.db:
                self.db.execute("ALTER TABLE incidents ADD COLUMN disable_attempted INTEGER NOT NULL DEFAULT 0")
        delivery_columns = {row[1] for row in self.db.execute("PRAGMA table_info(jira_deliveries)")}
        if "ticket_kind" not in delivery_columns:
            with self.db:
                self.db.execute("ALTER TABLE jira_deliveries ADD COLUMN ticket_kind TEXT")
        existing = self.db.execute("SELECT value FROM metadata WHERE key='instance'").fetchone()
        if existing and existing[0] != instance.rstrip("/"):
            self.db.close()
            raise ValueError("State database belongs to a different n8n URL; use a separate --state path")
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO metadata VALUES ('instance', ?)", (instance.rstrip("/"),))

    def close(self):
        self.db.close()

    def ingest(self, batch: list[Observation], settings: Settings, now: float, *, checkpoint=None):
        inserted = 0
        newest_inserted = None
        with self.db:
            for obs in batch:
                if not settings.accepts(obs.workflow_id, obs.mode):
                    continue
                if not math.isfinite(obs.started_at) or obs.started_at > now + settings.max_clock_skew_seconds:
                    raise ValueError("Execution timestamp is in the future; check host clocks")
                if obs.started_at <= now - settings.max_window:
                    continue
                cursor = self.db.execute("""INSERT OR IGNORE INTO observations
                    VALUES (?, ?, ?, ?, ?, ?, ?)""", dataclasses.astuple(obs))
                inserted += cursor.rowcount
                if cursor.rowcount:
                    newest_inserted = max(newest_inserted or obs.started_at, obs.started_at)
                elif obs.workflow_name:
                    self.db.execute("""UPDATE observations SET workflow_name=? WHERE execution_id=?
                        AND workflow_id=? AND workflow_name=''""", (obs.workflow_name, obs.execution_id, obs.workflow_id))
            if newest_inserted is not None:
                self.db.execute("INSERT OR REPLACE INTO metadata VALUES ('last_observation_received', ?)", (iso(now),))
                self.db.execute("INSERT OR REPLACE INTO metadata VALUES ('last_observation_event_time', ?)", (iso(newest_inserted),))
            if checkpoint:
                self.db.execute("INSERT OR REPLACE INTO metadata VALUES (?, ?)", checkpoint)
        return inserted

    def execution_count(self, settings: Settings, workflow_id: str, policy: Policy, now: float) -> int:
        excluded_modes = sorted(settings.excluded_modes)
        mode_filter = (" AND mode NOT IN (" + ",".join("?" for _ in excluded_modes) + ")"
                       if excluded_modes else "")
        contained_at = self.db.execute("SELECT MAX(verified_at) FROM incidents WHERE workflow_id=?",
                                       (workflow_id,)).fetchone()[0]
        since = max(now - policy.window_seconds, contained_at or 0)
        return self.db.execute("""SELECT COUNT(*) FROM observations
            WHERE workflow_id=? AND started_at>? AND started_at<=?""" + mode_filter,
            (workflow_id, since, now, *excluded_modes)).fetchone()[0]

    def evaluate(self, settings: Settings, now: float):
        events = []
        workflows = {r[0] for r in self.db.execute("SELECT DISTINCT workflow_id FROM observations")}
        workflows.update(r[0] for r in self.db.execute("SELECT workflow_id FROM incidents WHERE closed_at IS NULL"))
        with self.db:
            for workflow_id in sorted(workflows):
                if not settings.accepts(workflow_id, ""):
                    continue
                policy = settings.policy(workflow_id)
                count = self.execution_count(settings, workflow_id, policy, now)
                incident = self.db.execute("SELECT * FROM incidents WHERE workflow_id=? AND closed_at IS NULL",
                                           (workflow_id,)).fetchone()
                if incident and incident["action"] in {"verified", "already_inactive"}:
                    self.db.execute("UPDATE incidents SET closed_at=? WHERE id=?", (now, incident["id"]))
                    incident = None
                if count < policy.warning:
                    if incident:
                        self.db.execute("UPDATE incidents SET count=? WHERE id=?", (count, incident["id"]))
                    if incident and now - incident["last_above"] >= settings.quiet_seconds and incident["action"] != "pending":
                        self.db.execute("UPDATE incidents SET closed_at=? WHERE id=?", (now, incident["id"]))
                        events.append(("incident_quiet", workflow_id, count))
                    continue
                severity = "disable" if count >= policy.disable else "warning"
                if not incident:
                    named = self.db.execute("""SELECT workflow_name FROM observations WHERE workflow_id=?
                        AND workflow_name!='' ORDER BY started_at DESC LIMIT 1""", (workflow_id,)).fetchone()
                    name = named["workflow_name"] if named else workflow_id
                    action = "pending" if severity == "disable" and settings.enforce else (
                        "would_disable" if severity == "disable" else "none")
                    self.db.execute("""INSERT INTO incidents
                        (id,workflow_id,workflow_name,opened_at,last_above,severity,count,peak,
                         window_seconds,warning,disable,action,notification_required) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (uuid.uuid4().hex, workflow_id, name, now, now, severity, count, count,
                         policy.window_seconds, policy.warning, policy.disable, action, int(settings.jira_enabled)))
                    created = self.db.execute("SELECT * FROM incidents WHERE workflow_id=? AND closed_at IS NULL",
                                              (workflow_id,)).fetchone()
                    warning = dict(created)
                    warning.update(severity="warning", action="none", verified_at=None)
                    self.queue_notice(warning, settings, "warning")
                    events.append(("threshold_" + severity, workflow_id, count))
                    continue
                action = incident["action"]
                if severity == "disable" and action in {"none", "would_disable"}:
                    action = "pending" if settings.enforce else "would_disable"
                escalated = severity == "disable" and incident["severity"] != "disable"
                changed = escalated or action != incident["action"]
                self.db.execute("""UPDATE incidents SET last_above=?, count=?, peak=MAX(peak,?),
                    severity=?,action=?,window_seconds=?,warning=?,disable=? WHERE id=?""",
                    (now, count, count, "disable" if escalated else incident["severity"], action,
                     policy.window_seconds, policy.warning, policy.disable, incident["id"]))
                if changed:
                    events.append(("threshold_disable" if escalated else "containment_pending", workflow_id, count))
            self.db.execute("DELETE FROM observations WHERE started_at<=?",
                            (now - settings.max_window - settings.collection_overlap_seconds,))
        for event, workflow_id, count in events:
            emit(logging.WARNING, event, workflow_id=workflow_id, count=count, enforce=settings.enforce)

    def pending_actions(self, now: float):
        return self.db.execute("SELECT * FROM incidents WHERE action='pending' AND closed_at IS NULL AND next_action<=?",
                               (now,)).fetchall()

    def pending_notifications(self, now: float):
        return self.db.execute("""SELECT i.* FROM incidents i WHERE i.version>i.notified_version
            AND i.next_notification<=? AND NOT EXISTS (
              SELECT 1 FROM incidents older WHERE older.workflow_id=i.workflow_id
              AND older.version>older.notified_version AND
              (older.opened_at<i.opened_at OR (older.opened_at=i.opened_at AND older.id<i.id)))
            ORDER BY i.opened_at LIMIT 20""", (now,)).fetchall()

    def queue_notice(self, incident, settings: Settings, kind: str):
        fields = JiraClient.fields(incident, settings)
        fields.update(settings.jira.issue_fields())
        self.db.execute("""INSERT OR IGNORE INTO jira_deliveries
            (incident_id,version,operation,marker,fields,ticket_kind) VALUES (?,?,?,?,?,?)""",
            (incident["id"], incident["version"], "create",
             f"n8n-guard-notice-{incident['id']}-{incident['version']}", json.dumps(fields), kind))

    def maintain(self, settings: Settings, now: float):
        cutoff = now - settings.incident_retention_days * 86400
        with self.db:
            expired = self.db.execute("DELETE FROM observations WHERE started_at<=?",
                                     (now - settings.max_window - settings.collection_overlap_seconds,)).rowcount
            removed = self.db.execute("""DELETE FROM incidents WHERE id IN (
                SELECT id FROM incidents WHERE closed_at<=? AND action!='pending'
                AND (version<=notified_version OR (notification_required=0 AND ?=0
                     AND jira_key IS NULL AND create_attempted=0))
                ORDER BY closed_at LIMIT ?)""",
                (cutoff, int(settings.jira_enabled), settings.maintenance_batch_size)).rowcount
            self.db.execute("INSERT OR REPLACE INTO metadata VALUES ('last_maintenance', ?)", (iso(now),))
        # PASSIVE does not wait for readers or force them off their snapshots.
        checkpoint = tuple(self.db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone())
        emit(logging.INFO, "state_maintenance", observations_deleted=expired, incidents_deleted=removed,
             incident_retention_days=settings.incident_retention_days, wal_checkpoint=checkpoint)


def storage_status(path: Path):
    sizes = {}
    for suffix in ("", "-wal", "-shm"):
        try:
            sizes["database" if not suffix else suffix[1:]] = Path(str(path) + suffix).stat().st_size
        except FileNotFoundError:
            sizes["database" if not suffix else suffix[1:]] = 0
    disk = os.statvfs(path.parent)
    return {"file_bytes": sizes, "total_bytes": sum(sizes.values()),
            "free_disk_bytes": disk.f_bavail * disk.f_frsize}


def health_snapshot(settings: Settings, db: sqlite3.Connection, now: float):
    """Read-only local health report. No n8n API calls."""
    metadata = dict(db.execute("SELECT key,value FROM metadata"))
    if metadata.get("instance") != settings.base_url.rstrip("/"):
        raise ValueError("Health database belongs to a different n8n URL")
    policy = json.loads(metadata.get("health_policy", "{}"))
    stale = policy.get("stale_seconds", settings.health_stale_seconds)
    storage_limit = policy.get("storage_warning_bytes", settings.storage_warning_bytes)
    free_limit = policy.get("min_free_disk_bytes", settings.min_free_disk_bytes)
    issues = []
    updated = metadata.get("last_worker_tick")
    age = now - timestamp(updated) if updated else None
    if age is None or age < -settings.max_clock_skew_seconds or age > stale:
        issues.append("worker_stale")
    if metadata.get("runtime_stopped_at"):
        issues.append("guard_stopped")
    if metadata.get("last_collection_ok") == "false":
        issues.append("collection_failed")
    sources = json.loads(metadata.get("source_health", "{}"))
    if sources and sources["healthy"] < sources["total"]:
        issues.append("event_sources_unhealthy")
    pending, retrying = db.execute("""SELECT COUNT(*), COALESCE(SUM(next_action>0),0)
        FROM incidents WHERE action='pending' AND closed_at IS NULL""").fetchone()
    if retrying:
        issues.append("containment_retrying")
    notifications, oldest_notification = db.execute("""SELECT COUNT(*), MIN(opened_at) FROM incidents
        WHERE version>notified_version AND (notification_required=1 OR jira_key IS NOT NULL OR create_attempted=1)""").fetchone()
    notification_retries = db.execute("""SELECT COUNT(*) FROM incidents
        WHERE version>notified_version AND next_notification>0""").fetchone()[0]
    if notifications and metadata.get("runtime_jira_enabled") == "false":
        issues.append("jira_backlog_disabled")
    if metadata.get("runtime_jira_enabled") == "true" and metadata.get("jira_worker_ready") != "true":
        issues.append("jira_worker_unavailable")
    if notification_retries:
        issues.append("jira_delivery_retrying")
    storage = storage_status(settings.state_path)
    if storage["total_bytes"] >= storage_limit:
        issues.append("state_size_high")
    if storage["free_disk_bytes"] < free_limit:
        issues.append("disk_space_low")
    return {"healthy": not issues, "issues": issues, "input": metadata.get("runtime_input", settings.event_files.input_name),
            "enforce": metadata.get("runtime_enforce") == "true", "enforce_all": metadata.get("runtime_enforce_all") == "true",
            "worker_age_seconds": age,
            "last_collection_success": metadata.get("last_collection_success"), "sources": sources,
            "last_observation_received": metadata.get("last_observation_received"),
            "last_observation_event_time": metadata.get("last_observation_event_time"),
            "pending_actions": pending, "retrying_actions": retrying,
            "pending_notifications": notifications,
            "oldest_notification_opened_at": iso(oldest_notification) if oldest_notification else None,
            "incident_count": db.execute("SELECT COUNT(*) FROM incidents").fetchone()[0],
            "observation_count": db.execute("SELECT COUNT(*) FROM observations").fetchone()[0],
            "last_maintenance": metadata.get("last_maintenance"), "storage": storage}


class Guard:
    def __init__(self, settings: Settings, store: Store, client: N8nClient):
        self.settings, self.store, self.client = settings, store, client
        self.started = False
        self.next_maintenance = self.next_health = 0.0

    def start_runtime(self):
        self.started = True
        policy = {"stale_seconds": self.settings.health_stale_seconds,
                  "storage_warning_bytes": self.settings.storage_warning_bytes,
                  "min_free_disk_bytes": self.settings.min_free_disk_bytes}
        with self.store.db:
            self.store.db.executemany("INSERT OR REPLACE INTO metadata VALUES (?, ?)", [
                ("runtime_input", self.settings.event_files.input_name), ("runtime_enforce", str(self.settings.enforce).lower()),
                ("runtime_enforce_all", str(self.settings.enforce_all).lower()),
                ("runtime_jira_enabled", str(self.settings.jira_enabled).lower()),
                ("runtime_started_at", iso(time.time())), ("health_policy", json.dumps(policy))])
            self.store.db.execute("""DELETE FROM metadata WHERE key IN
                ('last_worker_tick','runtime_stopped_at','last_collection_ok','source_health','jira_worker_ready')""")
            if self.settings.jira_enabled:
                self.store.db.execute("UPDATE incidents SET notification_required=1 WHERE version>notified_version")

    def tick(self, *, collection_ok=None, sources=None, jira_ready=None):
        if not self.started:
            self.start_runtime()
        now = time.time()
        with self.store.db:
            self.store.db.execute("INSERT OR REPLACE INTO metadata VALUES ('last_worker_tick', ?)", (iso(now),))
            if collection_ok is not None:
                self.store.db.execute("INSERT OR REPLACE INTO metadata VALUES ('last_collection_ok', ?)",
                                      (str(collection_ok).lower(),))
                if collection_ok:
                    self.store.db.execute("INSERT OR REPLACE INTO metadata VALUES ('last_collection_success', ?)", (iso(now),))
            if sources is not None:
                self.store.db.execute("INSERT OR REPLACE INTO metadata VALUES ('source_health', ?)", (json.dumps(sources),))
            if jira_ready is not None:
                self.store.db.execute("INSERT OR REPLACE INTO metadata VALUES ('jira_worker_ready', ?)",
                                      (str(jira_ready).lower(),))
        clock = time.monotonic()
        if clock >= self.next_maintenance:
            self.store.maintain(self.settings, now)
            self.next_maintenance = clock + self.settings.maintenance_seconds
        if clock >= self.next_health:
            report = health_snapshot(self.settings, self.store.db, time.time())
            emit(logging.INFO if report["healthy"] else logging.ERROR, "guard_health", **report)
            self.next_health = clock + self.settings.health_log_seconds

    def containment_threshold_met(self, incident, policy: Policy, now: float) -> bool:
        workflow_id = incident["workflow_id"]
        count = self.store.execution_count(self.settings, workflow_id, policy, max(now, time.time()))
        if count >= policy.disable:
            return True
        with self.store.db:
            self.store.db.execute("""UPDATE incidents SET action='none',count=?,next_action=0,disable_attempted=0
                WHERE id=?""", (count, incident["id"]))
        emit(logging.INFO, "containment_expired", workflow_id=workflow_id, incident_id=incident["id"],
             count=count, disable=policy.disable)
        return False

    def contain(self, now: float):
        if not self.settings.enforce:
            return
        for incident in self.store.pending_actions(now):
            workflow_id = incident["workflow_id"]
            if not self.settings.accepts(workflow_id, ""):
                continue
            policy = self.settings.policy(workflow_id)
            attempted = bool(incident["disable_attempted"])
            if not attempted and not self.containment_threshold_met(incident, policy, now):
                continue
            try:
                workflow = self.client.workflow(workflow_id)
                name = clean_workflow_name(workflow.get("name")) or workflow_id
                if self.client.published(workflow):
                    # Resolve any previous ambiguous outcome through the GET above. Every new
                    # write requires a current breach, even when the status request was slow.
                    if not self.containment_threshold_met(incident, policy, now):
                        continue
                    with self.store.db:
                        self.store.db.execute("UPDATE incidents SET disable_attempted=1 WHERE id=?", (incident["id"],))
                    attempted = True
                    # A POST timeout is ambiguous. Read back before deciding to retry.
                    try:
                        self.client.disable(workflow_id)
                    except ApiError as error:
                        if error.status is not None and error.status < 500:
                            with self.store.db:
                                self.store.db.execute("UPDATE incidents SET disable_attempted=0 WHERE id=?", (incident["id"],))
                            raise
                    if self.client.published(self.client.workflow(workflow_id)):
                        raise ValueError("Workflow remains published after containment attempt")
                with self.store.db:
                    verified_at = time.time()
                    self.store.db.execute("""UPDATE incidents SET action=?,verified_at=?,closed_at=?,
                        workflow_name=?,next_action=0,version=version+? WHERE id=?""",
                        ("verified" if attempted else "already_inactive", verified_at, verified_at,
                         name, int(attempted), incident["id"]))
                    if attempted:
                        verified = self.store.db.execute("SELECT * FROM incidents WHERE id=?", (incident["id"],)).fetchone()
                        self.store.queue_notice(verified, self.settings, "disable")
                emit(logging.ERROR if attempted else logging.INFO,
                     "containment_verified" if attempted else "workflow_already_inactive",
                     workflow_id=workflow_id, incident_id=incident["id"])
            except (ApiError, ValueError) as error:
                retry = max(self.settings.action_retry_seconds, getattr(error, "retry_after", 0))
                with self.store.db:
                    self.store.db.execute("UPDATE incidents SET next_action=? WHERE id=?",
                                          (max(now, time.time()) + retry, incident["id"]))
                emit(logging.ERROR, "containment_failed", workflow_id=workflow_id, error=str(error))


# Runs through `node -e`, locally or through Docker, without a shell. The reader
# opens files read-only and returns only workflow-start metadata.
EVENT_FILE_READER_JS = r"""
const fs = require('fs');
const path = require('path');
function readSnapshot() {
  const [filename, encodedCursor, readExisting, encodedLimit, noFollow] = process.argv.slice(1);
  const cursor = JSON.parse(encodedCursor);
  const limit = Number(encodedLimit);
  const handles = [];
  const flags = fs.constants.O_RDONLY | fs.constants.O_NONBLOCK |
    (noFollow === '1' ? fs.constants.O_NOFOLLOW : 0);
  function open(name) {
    const fd = fs.openSync(name, flags);
    handles.push(fd);
    const stat = fs.fstatSync(fd, {bigint: true});
    if (!stat.isFile()) throw Object.assign(new Error(), {code: 'NOT_A_FILE'});
    const size = Number(stat.size);
    if (!Number.isSafeInteger(size)) throw Object.assign(new Error(), {code: 'FILE_TOO_LARGE'});
    return {fd, size, identity: String(stat.dev) + ':' + String(stat.ino)};
  }
  try {
    const active = open(filename);
    let selected = active, generation = 0, offset = 0, skip = false, gap = null;
    const directory = path.dirname(filename);
    const stem = path.basename(filename).replace(/\.log$/, '');
    const rotations = [];
    if (cursor && cursor.identity !== active.identity) {
      for (const name of fs.readdirSync(directory)) {
        if (!name.startsWith(stem + '-') || !name.endsWith('.log')) continue;
        const index = Number(name.slice(stem.length + 1, -4));
        if (!Number.isInteger(index) || index < 1) continue;
        rotations.push({name: path.join(directory, name), index});
      }
      for (const candidate of rotations) {
        let old;
        try { old = open(candidate.name); } catch { continue; }
        if (old.identity === cursor.identity) {
          selected = old; generation = candidate.index; break;
        }
      }
      if (selected === active) gap = 'previous_file_no_longer_retained';
    }
    if (cursor && selected.identity === cursor.identity) {
      if (Number.isSafeInteger(cursor.offset) && cursor.offset >= 0 && cursor.offset <= selected.size) {
        offset = cursor.offset; skip = cursor.skip_partial === true;
      } else { gap = 'file_truncated_or_invalid_cursor'; }
    } else if (!cursor && readExisting !== '1') {
      offset = selected.size;
      if (offset > 0) {
        const end = Buffer.alloc(1);
        fs.readSync(selected.fd, end, 0, 1, offset - 1);
        skip = end[0] !== 10;
      }
    }
    const buffer = Buffer.alloc(Math.min(limit, Math.max(0, selected.size - offset)));
    const length = fs.readSync(selected.fd, buffer, 0, buffer.length, offset);
    const bytes = buffer.subarray(0, length);
    const lastNewline = bytes.lastIndexOf(10);
    let consumed = 0, invalid = 0, lines = 0, events = [];
    if (lastNewline >= 0) {
      consumed = lastNewline + 1;
      let complete = bytes.subarray(0, consumed).toString('utf8').split('\n');
      complete.pop();
      if (skip) { complete.shift(); skip = false; }
      for (const line of complete) {
        if (!line.trim()) continue;
        lines++;
        let event;
        try { event = JSON.parse(line); } catch { invalid++; continue; }
        if (event && event.eventName === 'n8n.workflow.started') {
          const payload = event.payload || {};
          events.push({eventName: event.eventName, ts: event.ts, payload: {
            executionId: payload.executionId, workflowId: payload.workflowId,
            workflowName: typeof payload.workflowName === 'string' ? Array.from(payload.workflowName).slice(0, 200).join('') : undefined,
            mode: payload.mode, isManual: payload.isManual
          }});
        }
      }
    } else if (length === limit && length > 0) {
      // Bound oversized/corrupt lines; discard through their eventual newline.
      consumed = length;
      if (!skip) invalid++;
      skip = true;
    }
    if (generation > 0 && offset + length >= selected.size && consumed < length) {
      // An incomplete trailing record in an archived file cannot finish later.
      consumed = length; invalid++; skip = false;
    }
    let next = {identity: selected.identity, offset: offset + consumed, skip_partial: skip};
    let backlog = next.offset < selected.size && consumed > 0;
    if (generation > 0 && next.offset >= selected.size) {
      // Drain retained files in n8n's rotation order before the active file.
      const following = rotations.find(item => item.index === generation - 1);
      let successor = active;
      if (generation > 1 && following) successor = open(following.name);
      else if (generation > 1) gap = 'rotation_history_gap';
      next = {identity: successor.identity, offset: 0, skip_partial: false};
      backlog = true;
    }
    return {cursor: next, lines_read: lines, invalid_lines: invalid, events,
            backlog, gap, initialized: !cursor};
  } finally {
    for (const fd of handles) { try { fs.closeSync(fd); } catch {} }
  }
}
try { process.stdout.write(JSON.stringify(readSnapshot())); }
catch (error) {
  process.stdout.write(JSON.stringify({error: error.code || 'FILE_READER_ERROR'}));
  process.exitCode = 1;
}
"""


class EventFiles:
    def __init__(self, sources: dict[str, str], read_existing=False, *, config: EventFileSettings):
        validate_sources(sources)
        self.config = config
        self.read_existing = read_existing
        self.stats = {name: {"lines_read": 0, "starts_received": 0, "observations_inserted": 0,
                             "invalid_records": 0, "healthy": False, "last_start_event": None}
                      for name in sources}

    def cursor_key(self, source, path):
        return self.config.cursor_prefix + ":" + json.dumps([source, path], separators=(",", ":"))

    def log_source(self, source):
        return {"container" if isinstance(self.config, DockerSettings) else "source": source}

    def snapshot(self, source, path, cursor):
        command = ["node", "-e", EVENT_FILE_READER_JS, path, json.dumps(cursor),
                   "1" if self.read_existing else "0", str(self.config.read_bytes)]
        if isinstance(self.config, DockerSettings):
            command = ["docker", "--host", self.config.endpoint, "exec", source, *command]
        else:
            command.append("1")  # Reject symlinks at the event file on the host.
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=self.config.timeout_seconds,
                                    check=False, encoding="utf-8")
        except (OSError, subprocess.TimeoutExpired):
            raise ValueError(f"Event-file reader failed for {self.config.input_name}") from None
        try:
            document = json.loads(result.stdout)
        except ValueError:
            raise ValueError("Event-file reader returned no valid response; check source availability and path") from None
        if result.returncode or not isinstance(document, dict) or document.get("error"):
            code = document.get("error", "READ_FAILED") if isinstance(document, dict) else "READ_FAILED"
            code = code if isinstance(code, str) and re.fullmatch(r"[A-Z_]{1,40}", code) else "READ_FAILED"
            raise ValueError("Event-file read failed: " + code)
        if not isinstance(document.get("cursor"), dict) or not isinstance(document.get("events"), list):
            raise ValueError("Invalid event-file reader response")
        return document

    def collect_source(self, guard: Guard, source: str, path: str, *, stop=None):
        stats = self.stats[source]
        key = self.cursor_key(source, path)
        log_source = self.log_source(source)
        for _ in range(self.config.max_chunks):
            if stop is not None and stop.is_set():
                return
            stored = guard.store.db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
            cursor = json.loads(stored[0]) if stored else None
            result = self.snapshot(source, path, cursor)
            if stop is not None and stop.is_set():
                return
            now = time.time()
            observations, rejected = [], result["invalid_lines"]
            for event in result["events"]:
                try:
                    obs = Observation.from_event(event, now)
                except ValueError:
                    rejected += 1
                    continue
                if obs:
                    observations.append(dataclasses.replace(obs, source=self.config.source_prefix + source))
            inserted = guard.store.ingest(observations, guard.settings, now,
                                          checkpoint=(key, json.dumps(result["cursor"])))
            stats["lines_read"] += result["lines_read"]
            stats["starts_received"] += len(observations)
            stats["observations_inserted"] += inserted
            stats["invalid_records"] += rejected
            stats["healthy"] = True
            if observations:
                stats["last_start_event"] = iso(max(obs.started_at for obs in observations))
            if result["initialized"]:
                emit(logging.INFO, "event_file_attached", path=path, read_existing=self.read_existing, **log_source)
            if result["gap"]:
                emit(logging.ERROR, "event_file_history_gap", reason=result["gap"], **log_source)
            if rejected:
                emit(logging.WARNING, "event_file_records_rejected", count=rejected, **log_source)
            guard.store.evaluate(guard.settings, now)
            if stop is None or not stop.is_set():
                guard.contain(now)
            if not result["backlog"]:
                break
        else:
            emit(logging.WARNING, "event_file_backlog", **log_source)


def event_files_loop(guard: Guard, stop: threading.Event, sources: dict[str, str], *,
                     read_existing=False, once=False, jira_ready=None):
    if not guard.started:
        guard.start_runtime()
    reader = EventFiles(sources, read_existing, config=guard.settings.event_files)
    next_summary = 0
    while not stop.is_set():
        started = time.monotonic()
        failed = False
        for source, path in sources.items():
            if stop.is_set():
                break
            try:
                reader.collect_source(guard, source, path, stop=stop)
            except ValueError as error:
                if stop.is_set():
                    break
                if reader.stats[source].get("error") != str(error):
                    emit(logging.ERROR, "event_file_read_failed", path=path, error=str(error),
                         **reader.log_source(source))
                reader.stats[source]["healthy"] = False
                reader.stats[source]["error"] = str(error)
                failed = True
            else:
                reader.stats[source].pop("error", None)
        if stop.is_set():
            break
        now = time.time()
        guard.store.evaluate(guard.settings, now)
        guard.contain(now)
        guard.tick(collection_ok=not failed,
                   jira_ready=jira_ready.is_set() if jira_ready is not None else None,
                   sources={"healthy": sum(s["healthy"] for s in reader.stats.values()), "total": len(sources)})
        if time.monotonic() >= next_summary or once:
            emit(logging.INFO, "event_files_heartbeat", enforce=guard.settings.enforce,
                 healthy_sources=sum(s["healthy"] for s in reader.stats.values()), total_sources=len(sources),
                 starts_received=sum(s["starts_received"] for s in reader.stats.values()),
                 observations_inserted=sum(s["observations_inserted"] for s in reader.stats.values()),
                 sources=reader.stats)
            next_summary = time.monotonic() + 10
        if once:
            return int(failed or bool(guard.settings.enforce and guard.store.pending_actions(float("inf"))))
        stop.wait(max(0, reader.config.poll_seconds - (time.monotonic() - started)))
    return 0


class JiraClient:
    def __init__(self, config: JiraSettings, *, timeout: float = 5.0):
        self.config = config.validate()
        token = read_secret(config.token_file)
        if config.auth == "basic":
            auth = "Basic " + base64.b64encode(f"{config.email}:{token}".encode()).decode()
        else:
            auth = "Bearer " + token
        self.http = JsonHttp(config.base_url, {"Authorization": auth}, "jira", timeout)
        self.prefix = f"/rest/api/{config.api_version}"

    def check_access(self):
        identity = self.http.request("GET", self.prefix + "/myself")
        if not isinstance(identity, dict) or not (identity.get("name") or identity.get("accountId")):
            raise ValueError("Jira did not return an authenticated user")
        project = self.http.request("GET", self.prefix + "/project/" + urllib.parse.quote(self.config.project_key, safe=""))
        if not isinstance(project, dict) or project.get("key") != self.config.project_key:
            raise ValueError("Jira project response has an unexpected identity")
        types = project.get("issueTypes")
        if isinstance(types, list) and not any(row.get("name") == self.config.issue_type for row in types):
            raise ValueError("Configured Jira issue type is not available in the target project")
        required = {"BROWSE_PROJECTS": ("BROWSE_PROJECTS", "BROWSE"),
                    "CREATE_ISSUES": ("CREATE_ISSUES", "CREATE_ISSUE"),
                    "EDIT_ISSUES": ("EDIT_ISSUES", "EDIT_ISSUE"),
                    "ADD_COMMENTS": ("ADD_COMMENTS", "COMMENT_ISSUE")}
        params = {"projectKey": self.config.project_key}
        if self.config.api_version == 3:
            params["permissions"] = ",".join(required)
        result = self.http.request("GET", self.prefix + "/mypermissions",
                                   params=params)
        permissions = result.get("permissions") if isinstance(result, dict) else None
        if not isinstance(permissions, dict):
            raise ValueError("Invalid Jira permissions response")
        # Data Center responses may use singular legacy permission names.
        missing = [key for key, aliases in required.items() if not any(
            isinstance(permissions.get(alias), dict) and permissions[alias].get("havePermission") is True
            for alias in aliases)]
        if missing:
            raise ValueError("Missing Jira project permissions: " + ", ".join(missing))
        emit(logging.INFO, "jira_access_verified", project=self.config.project_key, issue_type=self.config.issue_type)

    @staticmethod
    def body_text(value):
        if isinstance(value, str):
            return value.replace("\r\n", "\n").strip()
        if isinstance(value, dict):
            if value.get("type") == "text":
                return value.get("text", "")
            return "\n".join(JiraClient.body_text(row) for row in value.get("content", []))
        return ""

    @staticmethod
    def notice_kind(fields):
        summary = fields.get("summary", "")
        if re.match(r"(?:\[n8n guard\]|n8n guard)\s*\[WARNING\]", summary):
            return "warning"
        if re.match(r"(?:\[n8n guard\]|n8n guard)\s*\[DISABLED\]", summary):
            return "disable"
        return None

    @classmethod
    def matches_workflow(cls, fields, settings: Settings, workflow_id: str, kind: str):
        url = settings.base_url.rstrip("/") + "/workflow/" + urllib.parse.quote(workflow_id, safe="")
        lines = cls.body_text(fields.get("description")).splitlines()
        return (cls.notice_kind(fields) == kind and "Workflow URL: " + url in lines
                and "Guard status: " + ("WARNING" if kind == "warning" else "DISABLED") in lines)

    def search_issues(self, *, open_only=False):
        uses_page_token = self.config.api_version == 3
        path = self.prefix + ("/search/jql" if uses_page_token else "/search")
        jql = f'project = "{self.config.project_key}" AND labels = "n8n-execution-guard"'
        if open_only:
            jql += " AND statusCategory != Done"
        body = {"jql": jql + " ORDER BY created ASC", "maxResults": self.config.search_page_size,
                "fields": ["summary", "description", "status", "labels"]}
        if not uses_page_token:
            body["startAt"] = 0
        for _ in range(self.config.search_max_pages):
            result = self.http.request("POST", path, body=body.copy())
            issues = result.get("issues") if isinstance(result, dict) else None
            if not isinstance(issues, list):
                raise ValueError("Unexpected Jira search response")
            yield from issues
            if uses_page_token:
                if result.get("isLast") is True:
                    return
                token = result.get("nextPageToken")
                if not isinstance(token, str) or not token or token == body.get("nextPageToken"):
                    raise ValueError("Jira search pagination did not advance")
                body["nextPageToken"] = token
                continue
            body["startAt"] += len(issues)
            total = result.get("total")
            if type(total) is int:
                if body["startAt"] >= total:
                    return
                if not issues:
                    raise ValueError("Jira search pagination did not advance")
            elif len(issues) < self.config.search_page_size:
                return
        raise ValueError("Jira search page budget exhausted")

    def find_open(self, settings, workflow_id, kind):
        for issue in self.search_issues(open_only=True):
            if self.matches_workflow(issue.get("fields", {}), settings, workflow_id, kind):
                return self.issue_key(issue)
        return None

    def find_created(self, fields):
        matches = []
        for issue in self.search_issues():
            candidate = issue.get("fields", {})
            if (candidate.get("summary") == fields["summary"] and
                    self.body_text(candidate.get("description")) == self.body_text(fields["description"])):
                matches.append(self.issue_key(issue))
        if len(matches) > 1:
            raise ValueError("Multiple Jira issues match the queued notification; reconcile manually")
        return matches[0] if matches else None

    @staticmethod
    def issue_key(document):
        key = document.get("key") if isinstance(document, dict) else None
        if not isinstance(key, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]*-[0-9]+", key):
            raise ValueError("Invalid Jira issue key in response")
        return key

    def open_issue(self, key: str, settings: Settings, workflow_id: str, kind: str):
        try:
            result = self.http.request("GET", self.prefix + "/issue/" + key,
                                       params={"fields": "summary,description,status,labels"})
        except ApiError as error:
            if error.status == 404:
                return None
            raise
        if self.issue_key(result) != key:
            raise ValueError("Jira issue response has an unexpected identity")
        fields = result.get("fields", {})
        category = fields.get("status", {}).get("statusCategory", {}).get("key")
        if category == "done":
            return None
        if category not in {"new", "indeterminate"}:
            raise ValueError("Jira issue status category is missing or unknown")
        return key if self.matches_workflow(fields, settings, workflow_id, kind) else None

    @staticmethod
    def status(incident: sqlite3.Row):
        if incident["action"] == "verified" and incident["verified_at"] is not None:
            return "DISABLED"
        if incident["action"] == "would_disable":
            return "DISABLE THRESHOLD (OBSERVATION)"
        if incident["action"] == "pending":
            return "DISABLE UNVERIFIED" if incident["next_action"] else "DISABLE PENDING"
        return "WARNING" if incident["severity"] == "warning" else "DISABLE UNVERIFIED"

    @classmethod
    def fields(cls, incident: sqlite3.Row, settings: Settings):
        status = cls.status(incident)
        text = "\n".join([
            f"Guard status: {status}",
            f"Workflow URL: {settings.base_url.rstrip('/')}/workflow/{urllib.parse.quote(incident['workflow_id'], safe='')}",
            f"Executions: {incident['count']} in {incident['window_seconds']} seconds",
            f"Thresholds: warning {incident['warning']}; disable {incident['disable']}",
            ("Disabled at: " + iso(incident["verified_at"]) if status == "DISABLED"
             else "Detected at: " + iso(incident["opened_at"])),
        ])
        description = text if settings.jira.api_version == 2 else {"type": "doc", "version": 1, "content": [
            {"type": "paragraph", "content": [{"type": "text", "text": line}]} for line in text.splitlines()]}
        instance = urllib.parse.urlsplit(settings.base_url).hostname
        return {"summary": f"[n8n guard][{status}] {instance}: {incident['workflow_name']}"[:250],
                "description": description}

    def comment_exists(self, key: str, body):
        offset = 0
        for _ in range(self.config.comment_max_pages):
            result = self.http.request("GET", self.prefix + "/issue/" + key + "/comment",
                                       params={"startAt": offset, "maxResults": self.config.comment_page_size})
            comments = result.get("comments") if isinstance(result, dict) else None
            total = result.get("total") if isinstance(result, dict) else None
            if not isinstance(comments, list) or type(total) is not int or total < 0:
                raise ValueError("Invalid Jira comments response")
            if any(self.body_text(row.get("body")) == self.body_text(body) for row in comments):
                return True
            offset += len(comments)
            if offset >= total:
                return False
            if not comments:
                raise ValueError("Jira comment pagination did not advance")
        raise ValueError("Jira comment page budget exhausted")

    @staticmethod
    def finish_notice(store: Store, plan, key=None):
        with store.db:
            store.db.execute("UPDATE jira_deliveries SET completed=1,issue_key=? WHERE incident_id=? AND version=?",
                             (key, plan["incident_id"], plan["version"]))
            store.db.execute("""UPDATE incidents SET jira_key=COALESCE(?,jira_key),
                notified_version=MAX(notified_version,?),create_attempted=0 WHERE id=?""",
                (key, plan["version"], plan["incident_id"]))

    def deliver(self, store: Store, incident: sqlite3.Row, settings: Settings):
        plan = store.db.execute("""SELECT * FROM jira_deliveries WHERE incident_id=? AND completed=0
            ORDER BY version LIMIT 1""", (incident["id"],)).fetchone()
        if not plan:
            plan = store.db.execute("SELECT * FROM jira_deliveries WHERE incident_id=? AND version=?",
                                    (incident["id"], incident["version"])).fetchone()
        if plan and plan["completed"]:
            return
        if not plan:
            if incident["version"] <= incident["notified_version"]:
                return
            if incident["create_attempted"] and not incident["jira_key"]:
                raise ValueError("Legacy Jira creation outcome unresolved; reconcile before sending new notifications")
            kind = ("disable" if incident["action"] == "verified" else
                    "warning" if incident["severity"] == "warning" and incident["action"] == "none" else None)
            if kind is None:
                with store.db:
                    store.db.execute("UPDATE incidents SET notified_version=version WHERE id=?", (incident["id"],))
                return
            with store.db:
                store.db.execute("UPDATE incidents SET notification_required=1 WHERE id=?", (incident["id"],))
                store.queue_notice(incident, settings, kind)
            plan = store.db.execute("SELECT * FROM jira_deliveries WHERE incident_id=? AND version=?",
                                    (incident["id"], incident["version"])).fetchone()
        fields = json.loads(plan["fields"])
        kind = self.notice_kind(fields)
        target = (plan["incident_id"], plan["version"])
        if not plan["attempted"]:
            lines = self.body_text(fields.get("description")).splitlines()
            quiet_update = any(line.startswith("Quiet: ") and line != "Quiet: no" for line in lines)
            if kind is None or quiet_update:
                self.finish_notice(store, plan)
                return
            if isinstance(fields["description"], str):
                fields["description"] = "\n".join(line for line in lines if not line.startswith(
                    ("Incident: ", "Workflow: ", "Guard notification: "))).strip()
            operation, key = plan["operation"], plan["issue_key"]
            if operation == "comment" and not self.open_issue(key, settings, incident["workflow_id"], kind):
                operation, key = "create", None
            if operation == "create":
                fields = {"summary": fields["summary"], "description": fields["description"],
                          **self.config.issue_fields()}
            with store.db:
                store.db.execute("""UPDATE jira_deliveries SET fields=?,ticket_kind=?,operation=?,issue_key=?
                    WHERE incident_id=? AND version=?""", (json.dumps(fields), kind, operation, key, *target))
            plan = store.db.execute("SELECT * FROM jira_deliveries WHERE incident_id=? AND version=?", target).fetchone()
        key = plan["issue_key"]
        if plan["operation"] == "create" and not plan["attempted"]:
            key = self.find_open(settings, incident["workflow_id"], kind)
            if key:
                key = self.open_issue(key, settings, incident["workflow_id"], kind)
                if not key:
                    raise ValueError("Jira search returned a closed/deleted issue; retry after index refresh")
            else:
                previous = store.db.execute("""SELECT d.issue_key FROM jira_deliveries d
                    JOIN incidents i ON i.id=d.incident_id WHERE i.workflow_id=? AND d.ticket_kind=?
                    AND d.completed=1 AND d.issue_key IS NOT NULL
                    ORDER BY i.opened_at DESC,d.version DESC LIMIT 1""",
                    (incident["workflow_id"], kind)).fetchone()
                if previous:
                    key = self.open_issue(previous["issue_key"], settings, incident["workflow_id"], kind)
            if key:
                fields = {name: fields[name] for name in ("summary", "description")}
                with store.db:
                    store.db.execute("""UPDATE jira_deliveries SET operation='comment',issue_key=?,fields=?
                        WHERE incident_id=? AND version=?""", (key, json.dumps(fields), *target))
                plan = store.db.execute("SELECT * FROM jira_deliveries WHERE incident_id=? AND version=?", target).fetchone()
        if plan["operation"] == "create":
            if not key and plan["attempted"]:
                key = self.find_created(fields)
                if not key:
                    raise ValueError("Jira creation outcome unresolved; searching for the queued content, no duplicate create")
            if not key:
                result = self.send_once(store, plan, "POST", self.prefix + "/issue", {"fields": fields})
                key = self.issue_key(result)
        elif plan["attempted"]:
            if not self.comment_exists(key, fields["description"]):
                raise ValueError("Jira comment outcome unresolved; searching for the queued content, no duplicate comment")
        else:
            self.http.request("PUT", self.prefix + "/issue/" + key,
                              body={"fields": {"summary": fields["summary"], "labels": ["n8n-execution-guard"]}})
            self.send_once(store, plan, "POST", self.prefix + "/issue/" + key + "/comment",
                           {"body": fields["description"]})
        self.finish_notice(store, plan, key)
        emit(logging.INFO, "jira_delivered", incident_id=plan["incident_id"], version=plan["version"],
             jira_key=key, operation=plan["operation"], ticket_kind=kind)

    def send_once(self, store: Store, plan: sqlite3.Row, method: str, path: str, body: dict):
        target = (plan["incident_id"], plan["version"])
        with store.db:
            store.db.execute("UPDATE jira_deliveries SET attempted=1 WHERE incident_id=? AND version=?", target)
        try:
            return self.http.request(method, path, body=body)
        except ApiError as error:
            if error.status in {400, 401, 403, 404, 422, 429}:
                with store.db:
                    store.db.execute("UPDATE jira_deliveries SET attempted=0 WHERE incident_id=? AND version=?", target)
            raise


def notification_loop(settings: Settings, stop: threading.Event, ready: threading.Event):
    try:
        while not stop.is_set():
            try:
                client = JiraClient(settings.jira, timeout=settings.http_timeout_seconds)
                with contextlib.closing(Store(settings.state_path, settings.base_url, initialize=False)) as store:
                    ready.set()
                    deliver_notifications(settings, client, store, stop)
            except Exception as error:
                ready.clear()
                emit(logging.ERROR, "jira_worker_unavailable", error_type=type(error).__name__)
                stop.wait(settings.jira.retry_seconds)
    finally:
        ready.clear()


def deliver_notifications(settings: Settings, client: JiraClient, store: Store, stop: threading.Event):
    while not stop.is_set():
        for incident in store.pending_notifications(time.time()):
            if stop.is_set():
                break
            try:
                client.deliver(store, incident, settings)
            except (ApiError, ValueError, KeyError) as error:
                delay = max(settings.jira.retry_seconds, getattr(error, "retry_after", 0))
                with store.db:
                    store.db.execute("UPDATE incidents SET next_notification=? WHERE id=?",
                                     (time.time() + delay, incident["id"]))
                emit(logging.ERROR, "jira_delivery_failed", incident_id=incident["id"], error=str(error))
        stop.wait(1)


@contextlib.contextmanager
def instance_lock(path: Path):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with open(str(path) + ".lock", "a", encoding="utf-8") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("Another guard is already using this state database") from None
        yield


def event_sources(arguments, configured):
    if not arguments:
        return dict(configured)
    sources = {}
    for value in arguments:
        source, separator, path = value.partition("=")
        if not separator or not source or not path or source in sources:
            raise ValueError("Use one --event-log SOURCE=/absolute/path per source")
        sources[source] = path
    validate_sources(sources)
    return sources


def read_secret(path: Path) -> str:
    with path.open("r", encoding="utf-8") as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) not in {0o400, 0o440, 0o600, 0o640}:
            raise ValueError(f"Credential file requires permissions 0400, 0440, 0600 or 0640: {path}")
        value = handle.read(16385).strip()
    if not value or len(value) > 16384 or any(c.isspace() for c in value):
        raise ValueError(f"Credential file must contain a single nonempty token: {path}")
    return value


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH, help="JSON deployment configuration (default: config.json beside the script)")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--enforce", action="store_true", help="Unpublish allowlisted workflows at the disable threshold")
    action.add_argument("--enforce-all", action="store_true", help="Unpublish any monitored workflow at the disable threshold")
    action.add_argument("--dry-run", action="store_true", help="Observe and log thresholds without unpublishing (default)")
    parser.add_argument("--api-key-file", type=Path, help="Protected file containing the n8n API key")
    parser.add_argument("--jira-token-file", type=Path, help="Protected file containing the Jira token")
    parser.add_argument("--state", type=Path, help="Persistent SQLite database")
    parser.add_argument("--only-workflow", action="append", help="Limit monitoring to this workflow ID; repeatable")
    parser.add_argument("--event-log", action="append", help="Override sources: SOURCE=/absolute/path; repeatable")
    parser.add_argument("--event-read-existing", action="store_true", help="Read the active file from the beginning on first attachment; default starts at EOF")
    parser.add_argument("--once", action="store_true", help="Collect once and exit; nonzero on collection or containment failure")
    checks = parser.add_mutually_exclusive_group()
    checks.add_argument("--check-config", action="store_true", help="Validate configuration without Docker, API calls or credential reads")
    checks.add_argument("--status", action="store_true", help="Print local health and recent incidents")
    checks.add_argument("--check-health", action="store_true", help="Read local health; exit 0 when healthy, 1 otherwise")
    checks.add_argument("--check-api", action="store_true", help="Verify n8n workflow-list access without changing n8n")
    checks.add_argument("--check-jira", action="store_true", help="Verify Jira identity, project and permissions without creating an issue")
    args = parser.parse_args(argv)
    os.umask(0o077)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    store = None
    try:
        settings = dataclasses.replace(load_config(args.config), enforce=args.enforce or args.enforce_all,
                                       enforce_all=args.enforce_all)
        if args.state:
            settings = dataclasses.replace(settings, state_path=args.state.resolve())
        if args.api_key_file:
            settings = dataclasses.replace(settings, api_key_file=args.api_key_file.resolve())
        if args.jira_token_file:
            settings = dataclasses.replace(settings, jira=dataclasses.replace(
                settings.jira, token_file=args.jira_token_file.resolve()))
        if args.event_log:
            section = "files" if settings.files.sources else "docker"
            reader = dataclasses.replace(settings.event_files, sources=event_sources(args.event_log, {}))
            settings = dataclasses.replace(settings, **{section: reader})
        if args.only_workflow:
            if any(not value.strip() for value in args.only_workflow):
                raise ValueError("Workflow IDs must not be empty")
            settings = dataclasses.replace(settings, only=frozenset(args.only_workflow))
        settings.validate()
        if args.check_config:
            emit(logging.INFO, "config_valid", config=str(args.config.resolve()))
            return 0
        if args.status or args.check_health:
            uri = settings.state_path.as_uri() + "?mode=ro"
            with contextlib.closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
                db.row_factory = sqlite3.Row
                report = health_snapshot(settings, db, time.time())
                if args.check_health:
                    print(json.dumps(report, indent=2))
                    return int(not report["healthy"])
                print(json.dumps({"health": report, "incidents": [dict(row) for row in db.execute(
                    "SELECT * FROM incidents ORDER BY opened_at DESC LIMIT 100")]}, indent=2))
            return 0
        if args.check_jira:
            JiraClient(settings.jira, timeout=settings.http_timeout_seconds).check_access()
            return 0
        key = read_secret(settings.api_key_file) if settings.enforce or args.check_api else ""
        client = N8nClient(settings, key)
        if args.check_api:
            result = client.http.request("GET", "/api/v1/workflows", params={"limit": 1})
            if not isinstance(result, dict) or not isinstance(result.get("data"), list):
                raise ValueError("Invalid workflow-list response")
            emit(logging.INFO, "api_access_verified", visible_workflows_on_first_page=len(result["data"]))
            return 0
        sources = settings.event_files.sources
        with instance_lock(settings.state_path):
            store = Store(settings.state_path, settings.base_url)
            guard = Guard(settings, store, client)
            guard.start_runtime()
            stop = threading.Event()
            for sig in (signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, lambda *_: stop.set())
            worker = None
            jira_ready = threading.Event() if settings.jira_enabled else None
            try:
                if jira_ready is not None:
                    thread = threading.Thread(target=notification_loop, args=(settings, stop, jira_ready), daemon=True)
                    try:
                        thread.start()
                        worker = thread
                    except RuntimeError as error:
                        emit(logging.ERROR, "jira_worker_unavailable", error_type=type(error).__name__)
                emit(logging.INFO, "guard_started", config=str(args.config.resolve()), base_url=settings.base_url,
                     input=settings.event_files.input_name,
                     enforce=settings.enforce, enforce_all=settings.enforce_all,
                     window_seconds=settings.default_policy.window_seconds,
                     warning=settings.default_policy.warning, disable=settings.default_policy.disable,
                     jira_enabled=settings.jira_enabled, only_workflows=sorted(settings.only),
                     incident_retention_days=settings.incident_retention_days)
                return event_files_loop(guard, stop, sources, read_existing=args.event_read_existing,
                                        once=args.once, jira_ready=jira_ready)
            finally:
                stop.set()
                if worker:
                    worker.join(timeout=settings.http_timeout_seconds + 1)
                with contextlib.suppress(sqlite3.Error):
                    with store.db:
                        store.db.execute("INSERT OR REPLACE INTO metadata VALUES ('runtime_stopped_at', ?)",
                                         (iso(time.time()),))
                emit(logging.INFO, "guard_stopped")
    except (ApiError, ValueError, sqlite3.Error, OSError) as error:
        emit(logging.CRITICAL, "guard_failed", error=str(error))
        return 1
    finally:
        if store:
            store.close()


if __name__ == "__main__":
    raise SystemExit(main())
