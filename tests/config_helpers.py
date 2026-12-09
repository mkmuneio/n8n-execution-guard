"""Isolated host configurations for local tests."""
import json
from pathlib import Path


EXAMPLE_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config.example.json"


def write_config(path, *, base_url="https://n8n.test.invalid", jira_enabled=False, jira_url=None, local=False):
    data = json.loads(EXAMPLE_CONFIG_PATH.read_text())
    data["base_url"] = base_url
    if not local:
        data["docker"] = data.pop("files")
    data["jira"].update(enabled=jira_enabled, base_url=jira_url or base_url)
    path.write_text(json.dumps(data))
    return path
