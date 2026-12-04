"""Standalone worker process for the Client Hunting pipeline.

Run under systemd as ``jarvis-client-hunting.service``::

    .venv/bin/python -m tools.client_hunting.service

Why a separate process?
-----------------------
The pipeline scrapes Facebook, downloads multi-megabyte store pages and runs
regex/HTML/phone extraction over them. Even with every CPU-bound step pushed
to worker threads, sharing an event loop with the Telegram bot means a slow
page can still delay polling. This worker owns the orchestrator, the
scheduler and all of that work; the bot process only polls Telegram.

Control channel
---------------
The bot writes ``start``/``stop`` requests to the ``control`` table in the
client hunting database (see :mod:`tools.client_hunting.control`). This
process polls that mailbox, heartbeats its liveness, and publishes
``running``/``idle`` state so the bot can answer ``/stop_client_hunting``
without sharing memory.
"""
from __future__ import annotations

import asyncio
import logging
import os
import signal
import sys
from datetime import datetime
from pathlib import Path

# Ensure project root is importable when launched via ``python -m``.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import pytz
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from core.logger import setup_logging
from tools.error_tracker import init as init_error_tracker
from tools.client_hunting.config import (
    LOGS_DIR,
    SCHEDULE_DAY,
    SCHEDULE_HOUR,
    SCHEDULE_MINUTE,
    TIMEZONE,
)
from tools.client_hunting.control import HuntingControl
from tools.client_hunting.orchestrator import ClientHuntingOrchestrator

logger = logging.getLogger("tools.client_hunting.service")

#: How often the worker looks for a new control request from the bot.
_CONTROL_POLL_INTERVAL_S = 1.0

#: How often the worker refreshes its liveness timestamp.
_HEARTBEAT_INTERVAL_S = 20.0


class ClientHuntingService:
    """Owns the orchestrator, the schedule and the control mailbox."""

    def __init__(self) -> None:
        self._orchestrator = ClientHuntingOrchestrator()
        self._control = HuntingControl()
        self._scheduler: AsyncIOScheduler | None = None
        self._task: asyncio.Task[None] | None = None
        self._shutdown = asyncio.Event()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def run(self) -> None:
        """Start the worker and block until shutdown is requested."""
        logger.info("Client hunting worker starting (pid=%d)", os.getpid())
        self._control.set_state("idle", pid=os.getpid())

        # Reuse the orchestrator's own scheduler slot so that
        # ``_schedule_weekly()`` (called when a session completes) is a no-op:
        # this service owns scheduling, because it must route every run
        # through ``_launch()`` to keep the control state accurate.
        self._scheduler = AsyncIOScheduler()
        self._orchestrator._scheduler = self._scheduler  # noqa: SLF001
        self._schedule_job()
        self._scheduler.start()

        self._install_signal_handlers()

        # Crash recovery: resume an unfinished session immediately.
        unfinished = self._orchestrator.get_unfinished_sessions()
        if unfinished:
            logger.info(
                "Unfinished session found: %s — resuming",
                unfinished[0].get("session_id"),
            )
            self._launch()
        else:
            logger.info(
                "No unfinished session — waiting for schedule (%s %02d:%02d %s)",
                SCHEDULE_DAY, SCHEDULE_HOUR, SCHEDULE_MINUTE, TIMEZONE,
            )

        control_task = asyncio.create_task(
            self._control_loop(), name="ch-control-loop",
        )
        heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(), name="ch-heartbeat",
        )

        try:
            await self._shutdown.wait()
        finally:
            control_task.cancel()
            heartbeat_task.cancel()
            for task in (control_task, heartbeat_task):
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass

            # Signal the pipeline first so it can checkpoint, then give it a
            # chance to wind down before hard-cancelling. Only do this when a
            # session is actually in flight: ``stop()`` marks the current
            # session as manually stopped.
            if self._task is not None and not self._task.done():
                await self._orchestrator.stop()
                try:
                    await asyncio.wait_for(self._task, timeout=20)
                except asyncio.TimeoutError:
                    logger.warning(
                        "Session did not stop within 20s — cancelling task"
                    )
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.debug("Session ended with error during shutdown",
                                 exc_info=True)

            if self._scheduler is not None and self._scheduler.running:
                self._scheduler.shutdown(wait=False)

            self._control.set_state("idle", pid=os.getpid())
            self._control.close()
            logger.info("Client hunting worker stopped")

    def _install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, self._shutdown.set)
            except NotImplementedError:  # pragma: no cover — non-POSIX
                pass

    # ------------------------------------------------------------------
    # Scheduling
    # ------------------------------------------------------------------

    def _schedule_job(self) -> None:
        """Register the daily/weekly cron job from ``.env``."""
        if self._scheduler is None:
            return
        try:
            tz = pytz.timezone(TIMEZONE)
        except Exception:
            logger.warning("Invalid timezone %s — falling back to UTC", TIMEZONE)
            tz = pytz.UTC

        day = SCHEDULE_DAY
        hour = max(0, min(23, SCHEDULE_HOUR))
        minute = max(0, min(59, SCHEDULE_MINUTE))

        self._scheduler.add_job(
            self._launch,
            trigger="cron",
            day_of_week=day,
            hour=hour,
            minute=minute,
            timezone=tz,
            id="client_hunting_run",
            replace_existing=True,
        )
        logger.info(
            "Client hunting scheduled: %s %02d:%02d (%s)",
            day if day != "*" else "every day", hour, minute, TIMEZONE,
        )

    def _launch(self) -> None:
        """Start a session unless one is already in flight."""
        if self._task is not None and not self._task.done():
            logger.info("Session already running — ignoring start request")
            return
        self._control.set_state("running", pid=os.getpid())
        self._task = asyncio.create_task(
            self._orchestrator.start(), name="ch-session",
        )
        self._task.add_done_callback(self._on_session_done)

    def _on_session_done(self, task: asyncio.Task[None]) -> None:
        self._task = None
        try:
            self._control.set_state("idle", pid=os.getpid())
        except Exception:
            logger.exception("Failed to publish idle state")
        if task.cancelled():
            logger.info("Session task cancelled")
            return
        exc = task.exception()
        if exc is not None:
            logger.error(
                "Session task failed: %s", exc, exc_info=exc,
            )

    # ------------------------------------------------------------------
    # Background loops
    # ------------------------------------------------------------------

    async def _control_loop(self) -> None:
        """Consume ``start``/``stop`` requests written by the bot."""
        while True:
            try:
                request = await asyncio.to_thread(self._control.take_request)
            except Exception:
                logger.exception("Control mailbox read failed")
                request = ""

            if request == "stop":
                logger.info("Control: stop requested")
                await self._orchestrator.stop()
            elif request == "start":
                logger.info("Control: start requested")
                self._launch()
            elif request:
                logger.warning("Control: ignoring unknown request %r", request)

            await asyncio.sleep(_CONTROL_POLL_INTERVAL_S)

    async def _heartbeat_loop(self) -> None:
        """Prove liveness so the bot does not show a dead worker as running."""
        while True:
            await asyncio.sleep(_HEARTBEAT_INTERVAL_S)
            try:
                await asyncio.to_thread(self._control.heartbeat)
            except Exception:
                logger.debug("Heartbeat failed", exc_info=True)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

async def _amain() -> int:
    # A dedicated log file: the bot process already owns client_hunting.log,
    # and two processes must never rotate the same file.
    setup_logging(
        client_hunting_log_path=LOGS_DIR / "client_hunting_worker.log",
    )
    # Separate error store: the tracker rewrites a whole JSON file with no
    # file locking, so two processes must not share one path.
    init_error_tracker(errors_path=LOGS_DIR / "_errors_client_hunting.json")
    logger.info(
        "Worker boot at %s",
        datetime.now().astimezone().isoformat(timespec="seconds"),
    )

    service = ClientHuntingService()
    await service.run()
    return 0


def main() -> None:
    try:
        sys.exit(asyncio.run(_amain()))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
