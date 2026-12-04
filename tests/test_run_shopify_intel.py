from __future__ import annotations

import asyncio
import importlib
import logging
import re
from pathlib import Path


RUNNER_PATH = Path("scripts/run_shopify_intel.py")


def _load_runner():
    assert RUNNER_PATH.exists(), "one-shot runner not implemented"
    return importlib.import_module("scripts.run_shopify_intel")


def test_run_once_awaits_hunting_cycle_and_does_not_create_task(monkeypatch):
    runner = _load_runner()
    called: dict[str, object] = {"order": [], "hunting_cycle": None}

    class FakeAgent:
        def __init__(self):
            called["order"].append("constructed")  # type: ignore[union-attr]

        async def _hunting_cycle(self, timestamp: str):
            called["order"].append("hunting_cycle_started")  # type: ignore[union-attr]
            await asyncio.sleep(0)
            called["hunting_cycle"] = timestamp
            called["order"].append("hunting_cycle_finished")  # type: ignore[union-attr]

        async def handle_command(self, args: str):  # pragma: no cover - must not be called
            raise AssertionError("handle_command must not be used by one-shot runner")

    def fail_create_task(coro, *args, **kwargs):  # pragma: no cover - must not be called
        coro.close()
        raise AssertionError("asyncio.create_task must not be used by one-shot runner")

    monkeypatch.setattr(runner, "ShopifyIntelAgent", FakeAgent)
    monkeypatch.setattr(runner.sdb, "reset_stuck", lambda: called["order"].append("reset_stuck"))  # type: ignore[union-attr]
    monkeypatch.setattr(runner.asyncio, "create_task", fail_create_task)

    asyncio.run(runner.run_once())

    order = called["order"]
    assert order == [
        "constructed",
        "reset_stuck",
        "hunting_cycle_started",
        "hunting_cycle_finished",
    ]
    timestamp = called["hunting_cycle"]
    assert isinstance(timestamp, str)
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}", timestamp)


def test_main_configures_stdout_logging(monkeypatch):
    runner = _load_runner()
    called = {"configured": False, "ran": False}

    def fake_configure_stdout_logging() -> None:
        called["configured"] = True

    async def fake_run_once() -> None:
        called["ran"] = True

    monkeypatch.setattr(runner, "_configure_stdout_logging", fake_configure_stdout_logging, raising=False)
    monkeypatch.setattr(runner, "run_once", fake_run_once)

    assert runner.main() == 0
    assert called == {"configured": True, "ran": True}


def test_main_returns_zero_and_awaits_run_once(monkeypatch):
    runner = _load_runner()
    called = {"ran": False}

    async def fake_run_once() -> None:
        called["ran"] = True

    monkeypatch.setattr(runner, "run_once", fake_run_once)
    assert runner.main() == 0
    assert called["ran"] is True
