"""Cross-process control channel for the Client Hunting worker.

The Telegram bot (``jarvis.service``) and the client hunting pipeline
(``jarvis-client-hunting.service``) are **separate processes**:

* the bot process must stay responsive — it only polls Telegram and does
  light work;
* the worker process owns the orchestrator, the scheduler and every
  CPU-heavy scrape/analysis.

They coordinate through a tiny key/value mailbox in the shared client
hunting SQLite database (WAL mode, already used by
:mod:`tools.client_hunting.database`):

==========  =========================================================
``request`` written by the bot: ``stop`` / ``start`` / ``""``
``state``   written by the worker: ``running`` / ``idle``
``pid``     worker process id
``heartbeat`` epoch seconds, refreshed by the worker every few seconds
==========  =========================================================

The worker consumes ``request`` (read + clear) and acts on it.
:meth:`HuntingControl.is_running` requires ``state == 'running'`` **and** a
heartbeat fresher than :data:`STALE_AFTER_SECONDS`, so a crashed or killed
worker never appears alive.
"""
from __future__ import annotations

import sqlite3
import threading
import time
from typing import Any

from tools.client_hunting.config import DB_PATH

#: A worker whose heartbeat is older than this is considered dead.
STALE_AFTER_SECONDS: float = 90.0

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS control (
    key         TEXT PRIMARY KEY,
    value       TEXT NOT NULL DEFAULT '',
    updated_at  REAL NOT NULL DEFAULT 0
);
"""

_KEYS = ("request", "state", "pid", "heartbeat")


class HuntingControl:
    """Thread-safe handle on the client hunting control mailbox."""

    def __init__(self, db_path: str | None = None) -> None:
        self._path = str(db_path or DB_PATH)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self._path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        with self._lock:
            self._conn.executescript(_SCHEMA_SQL)
            for key in _KEYS:
                self._conn.execute(
                    "INSERT OR IGNORE INTO control (key, value, updated_at) "
                    "VALUES (?, '', 0)",
                    (key,),
                )
            self._conn.commit()

    # ------------------------------------------------------------------
    # Low-level helpers
    # ------------------------------------------------------------------

    def _read_all(self) -> dict[str, str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT key, value FROM control"
            ).fetchall()
        return {row["key"]: row["value"] for row in rows}

    def _write(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE control SET value = ?, updated_at = ? WHERE key = ?",
                (value, time.time(), key),
            )
            self._conn.commit()

    # ------------------------------------------------------------------
    # Bot side (requests + status reads)
    # ------------------------------------------------------------------

    def request_stop(self) -> None:
        """Ask the worker to stop the current session."""
        self._write("request", "stop")

    def request_start(self) -> None:
        """Ask the worker to start a session now."""
        self._write("request", "start")

    def clear_request(self) -> None:
        """Drop any pending request (e.g. it was already handled)."""
        self._write("request", "")

    def snapshot(self) -> dict[str, Any]:
        """Return the current mailbox contents (for /status style replies)."""
        values = self._read_all()
        try:
            heartbeat = float(values.get("heartbeat") or 0)
        except ValueError:
            heartbeat = 0.0
        try:
            pid = int(values.get("pid") or 0)
        except ValueError:
            pid = 0
        return {
            "request": values.get("request", ""),
            "state": values.get("state", ""),
            "pid": pid,
            "heartbeat": heartbeat,
            "heartbeat_age": (time.time() - heartbeat) if heartbeat else None,
        }

    def is_running(self) -> bool:
        """True only if the worker says *running* and is still heartbeating."""
        values = self._read_all()
        if values.get("state") != "running":
            return False
        try:
            heartbeat = float(values.get("heartbeat") or 0)
        except ValueError:
            return False
        return (time.time() - heartbeat) <= STALE_AFTER_SECONDS

    # ------------------------------------------------------------------
    # Worker side (consume requests + publish state)
    # ------------------------------------------------------------------

    def take_request(self) -> str:
        """Atomically read and clear the pending request."""
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT value FROM control WHERE key = 'request'"
                ).fetchone()
                value = (row["value"] if row else "") or ""
                if value:
                    self._conn.execute(
                        "UPDATE control SET value = '', updated_at = ? "
                        "WHERE key = 'request'",
                        (time.time(),),
                    )
                self._conn.commit()
            except sqlite3.Error:
                self._conn.rollback()
                raise
        return value

    def set_state(self, state: str, *, pid: int | None = None) -> None:
        """Publish the worker state (``running`` / ``idle``) + fresh heartbeat."""
        now = time.time()
        with self._lock:
            self._conn.execute(
                "UPDATE control SET value = ?, updated_at = ? WHERE key = 'state'",
                (state, now),
            )
            self._conn.execute(
                "UPDATE control SET value = ?, updated_at = ? WHERE key = 'heartbeat'",
                (repr(now), now),
            )
            if pid is not None:
                self._conn.execute(
                    "UPDATE control SET value = ?, updated_at = ? WHERE key = 'pid'",
                    (str(pid), now),
                )
            self._conn.commit()

    def heartbeat(self) -> None:
        """Refresh the liveness timestamp without changing state."""
        now = time.time()
        with self._lock:
            self._conn.execute(
                "UPDATE control SET value = ?, updated_at = ? WHERE key = 'heartbeat'",
                (repr(now), now),
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass


__all__ = ["HuntingControl", "STALE_AFTER_SECONDS"]
