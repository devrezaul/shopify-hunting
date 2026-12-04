"""Async internet connectivity monitor with debounced status detection.

Uses a dual-probe strategy:
    1. TCP connect to ``8.8.8.8:53`` (fast, lightweight, no root required)
    2. HTTP HEAD fallback to ``google.com/generate_204`` (full TLS + HTTP stack)

A debounce mechanism prevents flapping — connectivity state only changes
after *threshold* consecutive results in the new state.

Usage::

    monitor = ConnectivityMonitor()
    await monitor.start()

    # In pipeline phases:
    await monitor.wait_for_online()   # blocks until internet back

    await monitor.stop()
"""
from __future__ import annotations

import asyncio
import logging

import httpx

logger = logging.getLogger(__name__)

# Probe targets
_TCP_TARGETS: list[tuple[str, int]] = [
    ("8.8.8.8", 53),       # Google DNS
    ("1.1.1.1", 53),       # Cloudflare DNS
]
_HTTP_PROBE_URL = "https://www.google.com/generate_204"


class ConnectivityMonitor:
    """Background task that watches internet connectivity and exposes
    an ``asyncio.Event``-based ``wait_for_online()`` coroutine.
    """

    def __init__(
        self,
        check_interval: float = 5.0,
        probe_timeout: float = 3.0,
        failure_threshold: int = 2,
        success_threshold: int = 1,
    ) -> None:
        self.check_interval = check_interval
        self.probe_timeout = probe_timeout
        self.failure_threshold = failure_threshold
        self.success_threshold = success_threshold

        # Public state: cleared when offline, set when online
        self._offline = asyncio.Event()

        # Internal
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._consecutive_failures = 0
        self._consecutive_successes = 0
        self._currently_online = True

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Launch the background monitoring task."""
        if self._task is not None:
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(
            self._run(), name="connectivity-monitor",
        )
        logger.info(
            "Connectivity monitor started (interval=%.1fs, "
            "fail_threshold=%d, success_threshold=%d)",
            self.check_interval, self.failure_threshold, self.success_threshold,
        )

    async def stop(self) -> None:
        """Cancel the background task."""
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
            logger.info("Connectivity monitor stopped")

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def wait_for_online(self) -> None:
        """Block until internet is restored.  Returns immediately if online."""
        if self._currently_online:
            return
        logger.warning("Internet appears offline — waiting for connectivity...")
        await self._offline.wait()
        logger.info("Internet connection restored — resuming")

    @property
    def is_online(self) -> bool:
        return self._currently_online

    # ------------------------------------------------------------------
    # Probing
    # ------------------------------------------------------------------

    async def _probe_tcp(self) -> bool:
        """Try TCP connect to well-known public DNS servers."""
        for host, port in _TCP_TARGETS:
            try:
                _, writer = await asyncio.wait_for(
                    asyncio.open_connection(host, port),
                    timeout=self.probe_timeout,
                )
                writer.close()
                await writer.wait_closed()
                return True
            except (OSError, asyncio.TimeoutError, ConnectionError):
                continue
        return False

    async def _probe_http(self) -> bool:
        """Fallback HTTP probe — verifies TLS + HTTP stack."""
        try:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(self.probe_timeout),
                headers={"User-Agent": "ConnectivityMonitor/1.0"},
            ) as client:
                resp = await client.get(_HTTP_PROBE_URL)
                return resp.status_code == 204
        except Exception:
            return False

    async def _probe(self) -> bool:
        """Combined probe: TCP first, HTTP fallback if TCP fails."""
        if await self._probe_tcp():
            return True
        return await self._probe_http()

    # ------------------------------------------------------------------
    # Background loop
    # ------------------------------------------------------------------

    async def _run(self) -> None:
        """Main monitor loop — runs until cancelled."""
        while not self._stop_event.is_set():
            try:
                online = await self._probe()

                if online == self._currently_online:
                    # No change — reset the opposite counter
                    if online:
                        self._consecutive_failures = 0
                    else:
                        self._consecutive_successes = 0
                elif online:
                    self._consecutive_successes += 1
                    self._consecutive_failures = 0
                    if self._consecutive_successes >= self.success_threshold:
                        self._currently_online = True
                        self._offline.clear()
                        logger.info("Connectivity restored")
                else:
                    self._consecutive_failures += 1
                    self._consecutive_successes = 0
                    if self._consecutive_failures >= self.failure_threshold:
                        self._currently_online = False
                        self._offline.set()
                        logger.warning("Internet connection lost — waiting for restore")
            except Exception as exc:
                logger.exception(
                    "Connectivity monitor probe failed: %s", exc,
                )

            await asyncio.sleep(self.check_interval)

        logger.info("Connectivity monitor loop ended")
