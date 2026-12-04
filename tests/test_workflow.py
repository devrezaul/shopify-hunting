from __future__ import annotations

from pathlib import Path

import yaml


WORKFLOW = Path(".github/workflows/shopify-hunting.yml")

REQUIRED_SECRETS = [
    "NOTION_TOKEN",
    "NOTION_SHOPIFY_HUNTING_DB",
    "NOTION_CLIENTS_HUNTING_DB",
    "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_CHAT_ID",
    "TIMEZONE",
    "NOTION_VERSION",
    "SHOPIFY_REQUEST_TIMEOUT",
    "SHOPIFY_FILTER_DAYS",
]


def test_shopify_hunting_workflow_contract():
    assert WORKFLOW.exists(), "workflow missing"
    text = WORKFLOW.read_text(encoding="utf-8")
    data = yaml.safe_load(text)

    on = data.get("on") or data.get(True) or {}
    assert "workflow_dispatch" in on
    assert "schedule" not in on
    assert on["workflow_dispatch"] is None or isinstance(on["workflow_dispatch"], dict)

    assert data["permissions"]["contents"] == "write"
    assert data["concurrency"]["cancel-in-progress"] is False

    job = data["jobs"]["hunt"]
    assert job["runs-on"] == "ubuntu-latest"
    assert job["timeout-minutes"] >= 1
    assert job["env"]["PYTHONUNBUFFERED"] == "1"

    env = job["env"]
    for secret in REQUIRED_SECRETS:
        assert f"secrets.{secret}" in env[secret]

    steps = job["steps"]
    step_text = "\n".join(str(step) for step in steps)
    assert "actions/checkout@v4" in step_text
    assert "actions/setup-python@v5" in step_text
    setup_python = next(step for step in steps if step.get("name") == "Setup Python")
    assert setup_python["with"]["python-version"] == "3.12"
    assert "python -m pip install -r requirements.txt" in step_text
    assert "PYTHONPATH=. python scripts/run_shopify_intel.py" in step_text
    assert "data/databases/shopify_intel.db" in step_text
    assert "git add -f data/databases/shopify_intel.db" in step_text

    save_step = next(step for step in steps if step.get("name") == "Save shopify_intel SQLite state")
    assert save_step["if"] == "always()"
