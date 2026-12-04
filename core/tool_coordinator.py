"""Cross-tool coordination — mutual exclusion between long-running tools.

Provides both sync and async interfaces so that sync tools
(Product Research in a thread) and async tools (Client Hunting
in its own process) can coordinate without overlapping.
"""
from __future__ import annotations

import asyncio
import threading
from typing import Any, Optional

_current_tool: Optional[str] = None
_cond = threading.Condition()
bot_ready = threading.Event()

# Cross-process view of client hunting (it runs in its own systemd unit).
# Created lazily so that importing this module stays cheap and does not touch
# the database before the app is ready.
_ch_control: Any = None
_ch_control_lock = threading.Lock()


def _client_hunting_running() -> bool:
    """Return True when the out-of-process client hunting worker is busy."""
    global _ch_control
    try:
        if _ch_control is None:
            with _ch_control_lock:
                if _ch_control is None:
                    from tools.client_hunting.control import HuntingControl

                    _ch_control = HuntingControl()
        return bool(_ch_control.is_running())
    except Exception:
        # Never let coordination bookkeeping break the caller.
        return False


# ------------------------------------------------------------------
# Sync API (used by Product Research thread)
# ------------------------------------------------------------------

def wait_until_free(tool_name: str) -> None:
    """Block the calling thread until no other tool is running.

    Returns immediately if *tool_name* is already the current tool
    (re-entrant safe) or if no tool is currently running.

    Client Hunting runs in a separate process, so its in-process flag is
    never set here — the control mailbox is checked instead.
    """
    while True:
        with _cond:
            blocked = _current_tool is not None and _current_tool != tool_name
        if not blocked and not (
            tool_name != "client_hunting" and _client_hunting_running()
        ):
            return
        with _cond:
            _cond.wait(timeout=2.0)


def mark_running(tool_name: str) -> None:
    """Mark *tool_name* as the currently running tool."""
    global _current_tool
    with _cond:
        _current_tool = tool_name
        _cond.notify_all()


def mark_idle() -> None:
    """Mark that no tool is currently running."""
    global _current_tool
    with _cond:
        _current_tool = None
        _cond.notify_all()


def is_running() -> Optional[str]:
    """Return the name of the currently running tool, or ``None``."""
    with _cond:
        return _current_tool


# ------------------------------------------------------------------
# Async API (used by Client Hunting asyncio task)
# ------------------------------------------------------------------

async def wait_until_free_async(tool_name: str) -> None:
    """Async version of :func:`wait_until_free`."""
    await asyncio.to_thread(wait_until_free, tool_name)


async def mark_running_async(tool_name: str) -> None:
    """Async version of :func:`mark_running`."""
    mark_running(tool_name)


async def mark_idle_async() -> None:
    """Async version of :func:`mark_idle`."""
    mark_idle()
