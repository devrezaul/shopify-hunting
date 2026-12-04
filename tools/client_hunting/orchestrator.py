"""Orchestrator — manages the full 7-phase client hunting pipeline.

Pipeline phases:
    1. Facebook Ad Library Collection
    2. Product URL Filtering (built into the scraper)
    3. Initial Lead Database Storage
    4. Facebook Page Enrichment
    5. Store Qualification & Enrichment
    6. Create Notion Lead
    7. Completion
"""
from __future__ import annotations

import asyncio
import fcntl
import gc
import json
import logging
import os
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
import pytz

from tools.client_hunting.config import (
    NOTION_TOKEN,
    NOTION_CLIENTS_HUNTING_DB,
    TELEGRAM_BOT_TOKEN,
    TELEGRAM_CHAT_ID,
    TIMEZONE,
    SCHEDULE_DAY,
    SCHEDULE_HOUR,
    SCHEDULE_MINUTE,
    NOTION_RATE_LIMIT_RPS,
    NOTION_RATE_LIMIT_BURST,
    CLIENT_HUNTING_LOG_PATH,
    CLIENT_HUNTING_DIR,
)
from tools.client_hunting.connectivity import ConnectivityMonitor
from tools.client_hunting.database import ClientHuntingDB
from tools.client_hunting.scraper import FacebookScraper
from tools.client_hunting.store_analyzer import StoreAnalyzer
from tools.client_hunting.shopify_verifier import ShopifyVerifier
from tools.client_hunting.notion_client import NotionClient
from tools.client_hunting.notifier import Notifier
from core.tool_coordinator import (
    mark_running_async,
    mark_idle_async,
)
from tools.client_hunting.rate_limiter import TokenBucketRateLimiter
from tools.client_hunting.country_names import COUNTRY_NAMES
from tools.client_hunting.utils import (
    generate_session_id,
    load_niches,
    load_countries,
    validate_data_files,
)
from tools.error_tracker import log as track_error
from email_validator import validate_email, EmailNotValidError
from playwright.async_api import async_playwright

logger = logging.getLogger(__name__)

PAGE_AGE_LIMIT_DAYS = 50
_SCRAPE_HELPER = Path(__file__).resolve().parent / "scrape_helper.py"
_HEARTBEAT_INTERVAL_S = 15
_STALE_SESSION_SECONDS = 600
_LOCK_FILE = CLIENT_HUNTING_DIR / "orchestrator.lock"

class ClientHuntingOrchestrator:
    """Orchestrates the full client hunting lifecycle.

    Pipeline phases:
        1. Load niches/countries, create session
        2. For each niche: scrape Facebook Ad Library
        3. Store filtered records with status='New'
        4. Enrich Facebook page info (ID, creation date)
        5. Age-validate stores & run StoreAnalyzer
        6. Sync qualified leads to Notion
        7. Mark niche complete

    Supports start / stop / pause / resume controls and checkpoint
    persistence for graceful interruption.
    """

    def __init__(
        self,
        notifier: Notifier | None = None,
        db: ClientHuntingDB | None = None,
    ) -> None:
        self._notifier = notifier or Notifier(
            bot_token=TELEGRAM_BOT_TOKEN,
            chat_id=TELEGRAM_CHAT_ID,
        )
        self._db = db or ClientHuntingDB()
        self._stop_event = asyncio.Event()
        self._pause_event = asyncio.Event()
        self._pause_event.set()  # Not paused by default
        self._running = False
        self._current_session_id: str | None = None
        self._store_analyzer = StoreAnalyzer()
        self._shopify_verifier = ShopifyVerifier()
        self._scheduler: AsyncIOScheduler | None = None
        self._connectivity = ConnectivityMonitor()
        self._country_start_time: float = 0.0
        self._lock_file: Any | None = None

    # ------------------------------------------------------------------
    # Public helpers
    # ------------------------------------------------------------------

    def get_unfinished_sessions(self) -> list[dict[str, str]]:
        """Return all unfinished (non-completed) sessions for crash recovery."""
        return self._db.get_unfinished_sessions()

    # ------------------------------------------------------------------
    # Lifecycle: start / stop / pause / resume
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Begin a full client hunting session (or resume an unfinished one).

        Acquires an exclusive process-level lock (one instance at a time),
        then validates data files, checks Playwright availability, and
        enters the 7-phase pipeline loop.
        """
        if self._running:
            logger.warning("Orchestrator start() called while already running — ignoring")
            return

        if not self._try_acquire_lock():
            msg = (
                "Another Client Hunting instance is already running — refusing to start"
            )
            logger.warning(msg)
            await self._notifier.send_message(f"\u26D4 {msg}")
            return

        try:
            await self._start_locked()
        finally:
            self._release_lock()

    async def _start_locked(self) -> None:
        """Run validation and the session pipeline while holding the instance lock."""
        logger.info("Client Hunting orchestrator starting...")

        # --- Validate data files ---
        data_errors = validate_data_files()
        if data_errors:
            msg = "Data file validation failed: " + "; ".join(data_errors)
            logger.critical(msg)
            track_error(msg, severity="critical", location="orchestrator.start")
            await self._notifier.send_message(f"\u274C {msg}")
            return

        # --- Validate Playwright browsers ---
        if not await self._check_playwright_browsers():
            msg = (
                "Playwright browsers not installed. "
                "Run: playwright install"
            )
            logger.critical(msg)
            track_error(msg, severity="critical", location="orchestrator.start")
            await self._notifier.send_message(f"\u274C {msg}")
            return

        self._running = True
        self._stop_event.clear()
        self._pause_event.set()

        # --- Start connectivity monitor ---
        await self._connectivity.start()

        # --- Load data ---
        niches = load_niches()
        if not niches:
            msg = "No niches loaded — cannot start session"
            logger.error(msg)
            await self._notifier.send_message(f"\u274C {msg}")
            return

        countries = load_countries()
        if not countries:
            countries = [{"code": "US", "name": "United States"}]

        # --- Find or create session ---
        unfinished = self._db.get_unfinished_sessions()
        if unfinished:
            session = unfinished[0]
            session_id = session["session_id"]
            logger.info("Resuming unfinished session: %s", session_id)
            await self._notifier.send_message(
                f"\u267B\uFE0F Resuming session {session_id}"
            )
            # Reset failed session back to running
            if session.get("status") == "failed":
                self._db.update_session(
                    session_id, status="running", error=None,
                )
        else:
            country = countries[0]["code"]
            session_id = generate_session_id()
            self._db.create_session(session_id, country, countries_total=len(countries))
            logger.info("New session created: %s (country=%s)", session_id, country)
            await self._notifier.send_message(
                f"\U0001F680 New client hunting session started: {session_id}\n"
                f"Countries: {len(countries)}\n"
                f"Niches: {len(niches)}"
            )

        # --- Mark stale sessions as failed (only one session at a time) ---
        if unfinished:
            self._db.mark_stale_sessions_failed(
                exclude_session_id=session_id,
                stale_after_seconds=_STALE_SESSION_SECONDS,
            )
        else:
            self._db.mark_stale_sessions_failed(stale_after_seconds=_STALE_SESSION_SECONDS)

        self._current_session_id = session_id

        # --- Determine start indices ---
        start_country_idx = 0
        start_niche_idx = 0
        if unfinished:
            checkpoint = self._db.get_session_checkpoint(session_id)
            if checkpoint:
                start_country_idx = checkpoint.get("current_country_idx", 0)
                start_niche_idx = checkpoint["current_niche_idx"]
                logger.info(
                    "Resuming from country idx=%d, niche idx=%d",
                    start_country_idx, start_niche_idx,
                )

        # --- Pipeline loop ---
        heartbeat_task = asyncio.create_task(self._heartbeat_loop(session_id))
        await mark_running_async("client_hunting")
        try:
            await self._run_pipeline(
                session_id, countries,
                start_country_idx=start_country_idx,
                start_niche_idx=start_niche_idx,
            )
        except Exception as exc:
            logger.exception("Pipeline crashed: %s", exc)
            track_error(
                f"Pipeline crashed: {exc}",
                severity="critical",
                location="orchestrator._run_pipeline",
            )
            self._db.update_session(session_id, status="failed", error=str(exc))
            await self._notifier.send_message(
                f"\U0001F4A5 Pipeline crashed: {exc}"
            )
        finally:
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except asyncio.CancelledError:
                pass
            await mark_idle_async()
            await self._connectivity.stop()
            await self._shopify_verifier.close()
            self._running = False

        # --- Summary ---
        summary = self._db.get_session_summary(session_id)
        bd = summary["breakdown"]
        await self._notifier.send_message(
            f"\U0001F4CA Session Complete\n"
            f"\U0001F4CB {session_id}\n"
            f"\U0001F30D Countries: {summary['countries_completed']}/{summary['countries_total']}\n"
            f"\U0001F4DA Niches: {summary['niches_completed']}/{summary['niches_total']}\n"
            f"\U0001F4CA Total Records: {summary['total_records']}\n"
            f"   \u2705 Done: {bd.get('Done', 0)}\n"
            f"   \U0001F50D Analyzed: {bd.get('Analyzed', 0)}\n"
            f"   \U0001F50D fb_checked: {bd.get('fb_checked', 0)}\n"
            f"   \U0001F195 New: {bd.get('New', 0)}\n"
            f"   \u23ED Skip: {bd.get('Skip', 0)}"
        )

        # --- Pipeline completed successfully — clean ephemeral session data ---
        self._db.cleanup_completed_session()
        # Clear the log file for a fresh start next run
        open(CLIENT_HUNTING_LOG_PATH, "w").close()

        # --- Schedule weekly ---
        self._schedule_weekly()

    def _try_acquire_lock(self) -> bool:
        """Acquire process-level exclusive lock, or refuse if another
        instance already holds it (one orchestrator at a time)."""
        try:
            lock_file = open(_LOCK_FILE, "w")
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            lock_file.write(str(os.getpid()))
            lock_file.flush()
            self._lock_file = lock_file
            logger.info("Instance lock acquired (pid=%d)", os.getpid())
            return True
        except OSError:
            return False

    def _release_lock(self) -> None:
        """Release the instance lock (no-op if never acquired)."""
        if self._lock_file is None:
            return
        try:
            fcntl.flock(self._lock_file, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            self._lock_file.close()
        except OSError:
            pass
        self._lock_file = None
        logger.info("Instance lock released")

    async def _heartbeat_loop(self, session_id: str) -> None:
        """Periodically touch the session's ``updated_at`` to prove liveness."""
        while True:
            await asyncio.sleep(_HEARTBEAT_INTERVAL_S)
            try:
                self._db.heartbeat(session_id)
            except Exception:
                logger.debug(
                    "Heartbeat failed for %s", session_id, exc_info=True,
                )

    async def stop(self) -> None:
        """Gracefully stop the current session."""
        logger.info("Orchestrator: stop requested")
        self._stop_event.set()
        if self._current_session_id:
            self._db.update_session(
                self._current_session_id,
                status="stopped",
                manually_stopped=1,
            )
            await self._notifier.send_message(
                f"\u23F9 Session {self._current_session_id} stopped"
            )
        self._running = False

    async def pause(self) -> None:
        """Pause the session after the current phase completes."""
        logger.info("Orchestrator: pause requested")
        self._pause_event.clear()
        if self._current_session_id:
            await self._notifier.send_message(
                f"\u23F8\uFE0F Session {self._current_session_id} paused"
            )

    async def resume(self) -> None:
        """Resume a paused session."""
        logger.info("Orchestrator: resume requested")
        self._pause_event.set()
        if self._current_session_id:
            await self._notifier.send_message(
                f"\u25B6\uFE0F Session {self._current_session_id} resumed"
            )

    def is_running(self) -> bool:
        """Return ``True`` if a session is currently active."""
        return self._running

    def start_scheduler(self) -> None:
        """Start the weekly scheduler without beginning a session.

        Call this on system boot so that the weekly cron job is active.
        The scheduler will invoke ``start()`` automatically on the
        configured day/time from ``.env``.
        """
        logger.info(
            "Starting client hunting scheduler (env: %s %02d:%02d %s)",
            SCHEDULE_DAY, SCHEDULE_HOUR, SCHEDULE_MINUTE, TIMEZONE,
        )
        self._schedule_weekly()

    # ------------------------------------------------------------------
    # Pipeline
    # ------------------------------------------------------------------

    async def _run_pipeline(
        self, session_id: str, countries: list[dict],
        start_country_idx: int = 0, start_niche_idx: int = 0,
    ) -> None:
        """Execute the 7-phase pipeline for all countries and all niches.

        Iterates over *countries* in the outer loop and *niches* in the inner
        loop.  Sends a Telegram notification after each country completes,
        and a final overview when all countries + niches are done.
        """
        niches = load_niches()
        if not niches:
            logger.warning("No niches to process")
            return

        for c_idx, country_data in enumerate(countries):
            if self._stop_event.is_set():
                logger.info("Pipeline: stop event received — breaking")
                break

            # Skip countries before the start index (resume support)
            if c_idx < start_country_idx:
                logger.debug(
                    "Skipping country idx=%d (%s)",
                    c_idx, country_data.get("code", "?"),
                )
                continue

            country_code = country_data["code"]
            country_name = country_data.get("name", country_code)

            logger.info(
                ">>> [%d/%d] Processing country: %s (%s)",
                c_idx + 1, len(countries), country_name, country_code,
            )
            self._country_start_time = time.monotonic()

            # Reset niche start index for this country (only used on first resume)
            niche_start = start_niche_idx if c_idx == start_country_idx else 0

            for idx, niche in enumerate(niches):
                if self._stop_event.is_set():
                    logger.info("Pipeline: stop event received — breaking")
                    break

                # Skip niches before the start index (resume support)
                if idx < niche_start:
                    logger.debug(
                        "Skipping niche %s (idx=%d < start=%d)",
                        niche, idx, niche_start,
                    )
                    continue

                await self._connectivity.wait_for_online()
                await self._pause_event.wait()  # Respect pause

                # Check if this niche was already completed (must check overall phase,
                # not any single phase — scraping may be 'completed' while the
                # overall pipeline still has pending phases)
                progress = self._db.get_niche_progress(
                    session_id, niche, country=country_code, phase="overall",
                )
                if progress and progress.get("status") == "completed":
                    logger.info("Niche already completed, skipping: %s", niche)
                    continue

                logger.info(
                    ">>> [%d/%d] Processing niche: %s",
                    idx + 1, len(niches), niche,
                )

                # Run niche pipeline (no timeout — let it complete naturally)
                await self._run_niche_pipeline(session_id, niche, country_code)

                # Persist checkpoint after each niche
                self._db.update_session_checkpoint(session_id, idx + 1)

                # Brief pause between niches for DNS/system to settle
                # Force garbage collection to free any residual browser/memory
                gc.collect()
                await asyncio.sleep(3)

                logger.info(
                    "<<< [%d/%d] Niche complete: %s | checkpoint=%d",
                    idx + 1, len(niches), niche, idx + 1,
                )

            # Mark country checkpoint and reset niche index for next country
            self._db.update_session(
                session_id, current_country_idx=c_idx + 1, current_niche_idx=0,
            )
            logger.info(
                "Country %s (%s) complete — checkpoint at idx=%d",
                country_name, country_code, c_idx + 1,
            )
            # Per spec: detailed per-country notification
            country_elapsed = time.monotonic() - self._country_start_time
            all_records = self._db.get_records_by_status(session_id)
            country_recs = [r for r in all_records if r.get("country") == country_code]
            done = sum(1 for r in country_recs if r.get("status") == "Done")
            analyzed = sum(1 for r in country_recs if r.get("status") == "Analyzed")
            fb_checked = sum(1 for r in country_recs if r.get("status") == "fb_checked")
            new_st = sum(1 for r in country_recs if r.get("status") == "New")
            skipped = sum(1 for r in country_recs if r.get("status") == "Skip")
            await self._notifier.send_message(
                f"\u2705 Country {c_idx + 1}/{len(countries)}: "
                f"{country_name} ({country_code})\n"
                f"\u23F1 Duration: {country_elapsed / 60:.1f} min\n"
                f"\U0001F4CA Total: {len(country_recs)} records\n"
                f"   \u2705 Done: {done}\n"
                f"   \U0001F50D Analyzed: {analyzed}\n"
                f"   \U0001F50D fb_checked: {fb_checked}\n"
                f"   \U0001F195 New: {new_st}\n"
                f"   \u23ED Skip: {skipped}\n"
                f"\u27A1\uFE0F Moving to next country."
            )

        # Mark session complete
        self._db.update_session(session_id, status="completed")
        logger.info("Pipeline complete for session %s", session_id)

    async def _run_niche_pipeline(
        self, session_id: str, niche: str, country: str
    ) -> None:
        """Run the full 7-phase pipeline for a single niche.

        On resume, if a "stored" checkpoint exists for this niche,
        Phases 1–3.5 are skipped (scraping, storing, Shopify check)
        and the pipeline resumes directly from Phase 4 using the
        records that were already saved to the database.
        """
        logger.info("Processing niche: %s", niche)
        stored_count = 0  # May be populated by Phase 3 or via checkpoint

        # ------------------------------------------------------------------
        # Checkpoint check: was this niche already scraped + stored?
        # ------------------------------------------------------------------
        stored_urls = self._db.get_checkpoint(session_id, niche, "stored", country=country)
        if stored_urls is not None:
            logger.info(
                "Checkpoint found for niche=%s — "
                "%d stores already stored, skipping Phases 1–3.5",
                niche, len(stored_urls),
            )
            self._db.upsert_niche_progress(
                session_id, niche, "scraping", "completed", country=country,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "storing", "completed", country=country,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "shopify_check", "completed", country=country,
            )
        else:
            # ------------------------------------------------------------------
            # Phase 1-2: Facebook Ad Library Collection + Product URL Filtering
            # ------------------------------------------------------------------
            self._db.upsert_niche_progress(
                session_id, niche, "scraping", "running", country=country,
            )
            scraped_stores: list[dict[str, Any]] = []

            scrape_url = FacebookScraper._build_ads_library_url(niche, country)
            scrape_url = self._add_date_range(scrape_url)

            max_attempts = 3
            for attempt in range(1, max_attempts + 1):
                if self._stop_event.is_set():
                    break
                stderr_text = ""
                try:
                    proc = await asyncio.create_subprocess_exec(
                        sys.executable, str(_SCRAPE_HELPER),
                        "--niche", niche,
                        "--country", country,
                        "--url", scrape_url,
                        "--max-cards", "3000",
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
                    try:
                        stdout, stderr = await asyncio.wait_for(
                            proc.communicate(), timeout=600,
                        )
                        raw_stderr = (stderr or b"").decode("utf-8", errors="replace")
                        stderr_text = raw_stderr[:500]
                        # Forward scroll progress from subprocess to main log
                        for line in raw_stderr.splitlines():
                            if line.strip():
                                logger.info("[scrape_helper] %s", line.strip())
                    except asyncio.TimeoutError:
                        logger.warning(
                            "Scrape subprocess timed out after 600s "
                            "(attempt %d/%d) for niche=%s — killing...",
                            attempt, max_attempts, niche,
                        )
                        proc.kill()
                        await proc.wait()
                        raise TimeoutError("Scrape subprocess timed out")

                    if proc.returncode != 0:
                        raise RuntimeError(
                            f"Scrape helper exit code {proc.returncode}: {stderr_text}"
                        )

                    stores_data = json.loads(stdout.decode("utf-8"))
                    if not isinstance(stores_data, list):
                        raise RuntimeError(
                            f"Invalid output from scrape helper: "
                            f"expected list, got {type(stores_data).__name__}"
                        )
                    scraped_stores.extend(stores_data)
                    break
                except Exception as exc:
                    exc_str = str(exc)
                    full_msg = f"{exc_str} | {stderr_text}" if stderr_text else exc_str
                    is_retryable = (
                        "ERR_NAME_NOT_RESOLVED" in exc_str
                        or "ERR_NAME_NOT_RESOLVED" in stderr_text
                        or "TargetClosedError" in exc_str
                        or "TargetClosedError" in stderr_text
                        or "browser has been closed" in exc_str
                        or "BrokenPipeError" in exc_str
                        or "Broken pipe" in exc_str
                        or "timed out" in exc_str
                    )
                    if attempt < max_attempts and is_retryable:
                        logger.warning(
                            "Scrape attempt %d failed for niche=%s: %s "
                            "— retrying...",
                            attempt, niche, full_msg,
                        )
                        await asyncio.sleep(10)
                        continue
                    logger.exception(
                        "Scrape failed for niche=%s: %s", niche, full_msg,
                    )
                    track_error(
                        f"Scrape failed: {full_msg}", severity="high",
                        location=f"orchestrator.scrape({niche})",
                    )
                    self._db.upsert_niche_progress(
                        session_id, niche, "scraping", "failed",
                        country=country, error=full_msg,
                    )
                    return

            if not scraped_stores:
                logger.info("No stores found for niche: %s", niche)
                self._db.upsert_niche_progress(
                    session_id, niche, "scraping", "completed", country=country,
                )
                self._db.upsert_niche_progress(
                    session_id, niche, "overall", "completed", country=country,
                )
                return

            logger.info(
                "Scraped %d raw stores for niche=%s", len(scraped_stores), niche,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "scraping", "completed", country=country,
            )

            # ------------------------------------------------------------------
            # Phase 3: Initial Lead Database Storage
            # ------------------------------------------------------------------
            self._db.upsert_niche_progress(
                session_id, niche, "storing", "running", country=country,
            )
            stored_count = 0
            for store_data in scraped_stores:
                if self._stop_event.is_set():
                    break
                store_url = store_data.get("store_root_url", "")
                if not store_url:
                    continue
                self._db.store_record(session_id, niche, store_data)
                stored_count += 1

            logger.info("Stored %d records for niche=%s", stored_count, niche)
            self._db.upsert_niche_progress(
                session_id, niche, "storing", "completed", country=country,
            )

            # Persist checkpoint so future resumes skip Phases 1-3
            stored_url_list = [
                s["store_root_url"] for s in scraped_stores
                if s.get("store_root_url")
            ]
            self._db.save_checkpoint(
                session_id, niche, "stored", stored_url_list, country=country,
            )

            # ------------------------------------------------------------------
            # Phase 3.5: Shopify Verification — skip non-Shopify stores
            # ------------------------------------------------------------------
            self._db.upsert_niche_progress(
                session_id, niche, "shopify_check", "running", country=country,
            )
            new_records = self._db.get_records_by_niche(
                session_id, niche, status="New",
            )
            shopify_skipped = 0
            for record in new_records:
                if self._stop_event.is_set():
                    break
                store_url = record.get("store_root_url", "")
                if not store_url:
                    continue
                is_shopify = await self._shopify_verifier.verify(store_url)
                if not is_shopify:
                    self._db.update_record_status(
                        session_id, store_url, status="Skip",
                        error_log="Not a Shopify store",
                    )
                    shopify_skipped += 1
            if shopify_skipped:
                logger.info(
                    "Skipped %d non-Shopify stores for niche=%s",
                    shopify_skipped, niche,
                )
            self._db.upsert_niche_progress(
                session_id, niche, "shopify_check", "completed", country=country,
            )

        # ------------------------------------------------------------------
        # Phase 4: Facebook Page Enrichment
        # ------------------------------------------------------------------
        phase4_progress = self._db.get_niche_progress(
            session_id, niche, country=country, phase="fb_enrichment",
        )
        if phase4_progress and phase4_progress.get("status") == "completed":
            logger.info(
                "Phase 4 already completed for niche=%s — skipping", niche,
            )
            enriched_count = 0
            new_records: list[dict[str, Any]] = []
        else:
            self._db.upsert_niche_progress(
                session_id, niche, "fb_enrichment", "running", country=country,
            )
            new_records = self._db.get_records_by_niche(
                session_id, niche, status="New",
            )

            # Resume: skip records already enriched (checkpoint consulted),
            # so a mid-phase crash doesn't re-run expensive FB enrichment.
            skip_urls = set(
                self._db.get_checkpoint(
                    session_id, niche, "fb_enrichment", country=country,
                ) or []
            )
            if skip_urls:
                before = len(new_records)
                new_records = [
                    r for r in new_records
                    if r.get("store_root_url") not in skip_urls
                ]
                if len(new_records) != before:
                    logger.info(
                        "Resume: skipping %d already-enriched records "
                        "for niche=%s",
                        before - len(new_records), niche,
                    )

            # Phase 4 optimisation: one browser per niche instead of per record
            self._shared_pw = None
            self._shared_browser = None
            try:
                if new_records:
                    self._shared_pw = await async_playwright().start()
                    self._shared_browser = await self._shared_pw.chromium.launch(
                        headless=True,
                        args=[
                            "--no-sandbox",
                            "--disable-setuid-sandbox",
                            "--disable-dev-shm-usage",
                        ],
                    )

                enriched_count = 0
                completed_urls: list[str] = []
                for record in new_records:
                    if self._stop_event.is_set():
                        break
                    await self._connectivity.wait_for_online()
                    await self._pause_event.wait()
                    await asyncio.sleep(0.5)
                    try:
                        result_status = await self._enrich_facebook_page(
                            session_id, record,
                        )
                        enriched_count += 1
                        # Checkpoint only records that left the "New" state —
                        # a transient failure stays "New" and must be retried
                        # on resume, never silently skipped.
                        if result_status in ("fb_checked", "Skip"):
                            if record.get("store_root_url"):
                                completed_urls.append(record["store_root_url"])
                                self._db.save_checkpoint(
                                    session_id, niche, "fb_enrichment",
                                    completed_urls, country=country,
                                )
                    except Exception as exc:
                        logger.exception(
                            "Phase 4 failed for %s: %s",
                            record.get("fb_page_url", ""), exc,
                        )
                        track_error(
                            f"FB enrichment failed: {exc}",
                            severity="medium",
                            location=(
                                f"orchestrator.phase4({record.get('fb_page_url', '')})"
                            ),
                        )
            finally:
                if self._shared_browser is not None:
                    try:
                        await self._shared_browser.close()
                    except Exception:
                        pass
                    self._shared_browser = None
                if self._shared_pw is not None:
                    try:
                        await self._shared_pw.stop()
                    except Exception:
                        pass
                    self._shared_pw = None
                gc.collect()

            logger.info(
                "Enriched %d/%d FB pages for niche=%s",
                enriched_count, len(new_records), niche,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "fb_enrichment", "completed", country=country,
            )
            # Checkpoint for Phase 4 (incremental saves above already keep the
            # running list; refresh once more with the completed set).
            if completed_urls:
                self._db.save_checkpoint(
                    session_id, niche, "fb_enrichment", completed_urls, country=country,
                )

        # ------------------------------------------------------------------
        # Phase 5: Store Qualification & Enrichment
        # ------------------------------------------------------------------
        phase5_progress = self._db.get_niche_progress(
            session_id, niche, country=country, phase="analysis",
        )
        if phase5_progress and phase5_progress.get("status") == "completed":
            logger.info(
                "Phase 5 already completed for niche=%s — skipping", niche,
            )
            analyzed_count = 0
            fb_checked_records: list[dict[str, Any]] = []
        else:
            self._db.upsert_niche_progress(
                session_id, niche, "analysis", "running", country=country,
            )
            fb_checked_records = self._db.get_records_by_niche(
                session_id, niche, status="fb_checked",
            )

            # Resume: skip stores already analyzed (checkpoint consulted) so a
            # mid-phase crash doesn't re-scan stores (requests hit rate limits).
            skip_urls = set(
                self._db.get_checkpoint(
                    session_id, niche, "analysis", country=country,
                ) or []
            )
            if skip_urls:
                before = len(fb_checked_records)
                fb_checked_records = [
                    r for r in fb_checked_records
                    if r.get("store_root_url") not in skip_urls
                ]
                if len(fb_checked_records) != before:
                    logger.info(
                        "Resume: skipping %d already-analyzed stores "
                        "for niche=%s",
                        before - len(fb_checked_records), niche,
                    )

            analyzed_count = 0
            analyzed_urls: list[str] = []
            for record in fb_checked_records:
                if self._stop_event.is_set():
                    break
                await self._connectivity.wait_for_online()
                await self._pause_event.wait()
                await asyncio.sleep(0.3)  # rate-limit store scanning
                try:
                    await self._qualify_and_enrich_store(session_id, record)
                    analyzed_count += 1
                    # Incremental checkpoint so a resume skips this store.
                    if record.get("store_root_url"):
                        analyzed_urls.append(record["store_root_url"])
                        self._db.save_checkpoint(
                            session_id, niche, "analysis",
                            analyzed_urls, country=country,
                        )
                except Exception as exc:
                    logger.exception(
                        "Phase 5 failed for %s: %s",
                        record.get("store_root_url", ""), exc,
                    )
                    track_error(
                        f"Store qualification failed: {exc}",
                        severity="medium",
                        location=(
                            f"orchestrator.phase5("
                            f"{record.get('store_root_url', '')})"
                        ),
                    )

            logger.info(
                "Analyzed %d/%d stores for niche=%s",
                analyzed_count, len(fb_checked_records), niche,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "analysis", "completed", country=country,
            )
            # Checkpoint for Phase 5 (incremental saves keep the running list).
            if analyzed_urls:
                self._db.save_checkpoint(
                    session_id, niche, "analysis", analyzed_urls, country=country,
                )

        # ------------------------------------------------------------------
        # Phase 6: Create Notion Lead (spec lines 260-276)
        # ------------------------------------------------------------------
        phase6_progress = self._db.get_niche_progress(
            session_id, niche, country=country, phase="notion_sync",
        )
        if phase6_progress and phase6_progress.get("status") == "completed":
            logger.info(
                "Phase 6 already completed for niche=%s — skipping", niche,
            )
            notion_count = 0
            analyzed_records: list[dict[str, Any]] = []
        else:
            self._db.upsert_niche_progress(
                session_id, niche, "notion_sync", "running", country=country,
            )
            # Redesign: Phase 5 sets "Analyzed", Phase 6 syncs them to Notion
            analyzed_records = self._db.get_records_by_niche(
                session_id, niche, status="Analyzed",
            )

            # Resume: skip records already synced (checkpoint consulted) so a
            # mid-phase crash doesn't create duplicate Notion pages.
            skip_urls = set(
                self._db.get_checkpoint(
                    session_id, niche, "notion_sync", country=country,
                ) or []
            )
            if skip_urls:
                before = len(analyzed_records)
                analyzed_records = [
                    r for r in analyzed_records
                    if r.get("store_root_url") not in skip_urls
                ]
                if len(analyzed_records) != before:
                    logger.info(
                        "Resume: skipping %d already-synced records "
                        "for niche=%s",
                        before - len(analyzed_records), niche,
                    )

            notion_count = 0
            notion_urls: list[str] = []
            for record in analyzed_records:
                if self._stop_event.is_set():
                    break
                await self._connectivity.wait_for_online()
                await self._pause_event.wait()
                await asyncio.sleep(0.3)  # rate-limit Notion API calls
                try:
                    await self._sync_to_notion(record)
                    # Per spec Phase 7: fb_checked → Done after Notion creation
                    self._db.update_record_status(
                        session_id, record["store_root_url"], "Done",
                    )
                    notion_count += 1
                    # Incremental checkpoint so a resume skips this record.
                    if record.get("store_root_url"):
                        notion_urls.append(record["store_root_url"])
                        self._db.save_checkpoint(
                            session_id, niche, "notion_sync",
                            notion_urls, country=country,
                        )
                except Exception as exc:
                    logger.exception(
                        "Notion sync failed for %s: %s",
                        record.get("store_root_url", ""), exc,
                    )
                    track_error(
                        f"Notion sync failed: {exc}",
                        severity="medium",
                        location=(
                            f"orchestrator.phase6("
                            f"{record.get('store_root_url', '')})"
                        ),
                    )

            logger.info(
                "Synced %d/%d records to Notion for niche=%s",
                notion_count, len(analyzed_records), niche,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "notion_sync", "completed", country=country,
            )
            if notion_urls:
                self._db.save_checkpoint(
                    session_id, niche, "notion_sync", notion_urls, country=country,
                )

        # ------------------------------------------------------------------
        # Phase 7: Completion
        # ------------------------------------------------------------------
        # Per spec: niche overview logged — no Telegram per-niche to avoid spam
        new_records_count = len(new_records) if new_records else 0
        logger.info(
            "Niche %s completed: stored=%d, fb_enriched=%d/%d, "
            "analyzed=%d/%d, notion_synced=%d",
            niche, stored_count, enriched_count, new_records_count,
            analyzed_count, len(fb_checked_records), notion_count,
        )
        self._db.upsert_niche_progress(
            session_id, niche, "overall", "completed", country=country,
        )

    # ------------------------------------------------------------------
    # Phase 4 — Facebook Page Enrichment
    # ------------------------------------------------------------------

    async def _enrich_facebook_page(
        self, session_id: str, record: dict[str, Any]
    ) -> str:
        """Extract ``fb_page_id`` and ``fb_page_creation_date`` from the
        Facebook page transparency view.

        Opens ``{fb_page_url}?sk=about_profile_transparency`` with
        Playwright, closes the login modal if it appears, then parses
        the page text for the page ID and creation date.

        Returns the record's resulting status: ``"fb_checked"``/``"Skip"``
        (terminal) or ``"New"`` (transient failure, record must be retried)
        or ``""`` when there is nothing to enrich.
        """
        fb_page_url = record.get("fb_page_url", "")
        if not fb_page_url:
            return ""

        trans_url = fb_page_url.rstrip("/") + "?sk=about_profile_transparency"

        # Suppress TargetClosedError during Phase 4 (same as scraper)
        loop = asyncio.get_running_loop()
        orig_handler = loop.get_exception_handler()

        def _suppress_target_closed(l: Any, ctx: dict[str, Any]) -> None:
            exc = ctx.get("exception")
            if exc is not None and (
                "TargetClosedError" in type(exc).__name__
                or "Target closed" in str(exc)
            ):
                return
            if orig_handler:
                orig_handler(l, ctx)
            else:
                l.default_exception_handler(ctx)

        loop.set_exception_handler(_suppress_target_closed)

        fb_page_id = ""
        fb_page_creation_date = ""
        fb_ad_library_link = ""
        fb_phones = ""
        fb_emails_set: set[str] = set()
        enrichment_error = ""

        # Use shared browser from Phase 4 wrapper if available, else create own
        p = getattr(self, '_shared_pw', None)
        browser = getattr(self, '_shared_browser', None)
        _own_browser = False
        if browser is None:
            _own_browser = True
            p = await async_playwright().start()
            browser = await p.chromium.launch(
                headless=True,
                args=[
                    "--no-sandbox",
                    "--disable-setuid-sandbox",
                    "--disable-dev-shm-usage",
                ],
            )
        try:
            context = await browser.new_context(
                viewport={"width": 1280, "height": 900},
                user_agent=(
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/125.0.0.0 Safari/537.36"
                ),
            )
            page = await context.new_page()
            await page.goto(
                trans_url,
                wait_until="domcontentloaded",
                timeout=30000,
            )
            await page.wait_for_timeout(3000)

            # Close login modal if it appears
            try:
                close_btn = await page.query_selector('[aria-label="Close"]')
                if close_btn:
                    await close_btn.click()
                    await page.wait_for_timeout(1000)
            except Exception:
                pass

            # Get full page text
            text = await page.evaluate("() => document.body.innerText")

            # --- Extract fb_page_id ---
            id_match = re.search(
                r"(\d{10,})\s*Page\s*ID", text, re.IGNORECASE,
            )
            if id_match:
                fb_page_id = id_match.group(1)

            # --- Extract fb_page_creation_date ---
            # Facebook currently shows: "7 March 2024\nCreation date"
            # (date comes FIRST, then "Creation date" on the next line)
            date_match = re.search(
                r"(\d{1,2}\s+\w+(?:\s+\d{4})?)\s*\n\s*Creation\s*date",
                text,
                re.IGNORECASE,
            )
            # Fallback: old format "Page created 7 March 2024"
            if not date_match:
                date_match = re.search(
                    r"Page\s*created[:\s]*(\d{1,2}\s+\w+(?:\s+\d{4})?)",
                    text,
                    re.IGNORECASE,
                )
            if date_match:
                raw_date = date_match.group(1).strip()
                fb_page_creation_date = self._parse_facebook_date(raw_date)

            # --- Build fb_ad_library_link ---
            if fb_page_id:
                fb_ad_library_link = (
                    "https://www.facebook.com/ads/library/"
                    f"?ad_type=all&country=ALL"
                    f"&source=page-transparency-widget"
                    f"&view_all_page_id={fb_page_id}"
                )

            # --- Extract emails from Facebook About page ---
            try:
                about_page_url = fb_page_url.rstrip("/") + "/about"
                await page.goto(
                    about_page_url,
                    wait_until="domcontentloaded",
                    timeout=15000,
                )
                await page.wait_for_timeout(2000)
                about_text = await page.evaluate(
                    "() => document.body.innerText"
                )
                # Also extract JSON-LD structured data
                try:
                    jsonld_texts = await page.evaluate(
                        """() => {
                            const scripts = document.querySelectorAll(
                                'script[type="application/ld+json"]'
                            );
                            return Array.from(scripts).map(s => s.textContent);
                        }"""
                    )
                    about_text += "\n" + "\n".join(jsonld_texts)
                except Exception:
                    pass

                fb_emails_set = self._extract_fb_page_emails(about_text)

                # --- Extract phone numbers from Facebook About page ---
                try:
                    import phonenumbers
                    fb_phone_matches = phonenumbers.PhoneNumberMatcher(about_text, "US")
                    fb_phone_numbers: set[str] = set()
                    for match in fb_phone_matches:
                        phone = phonenumbers.format_number(
                            match.number,
                            phonenumbers.PhoneNumberFormat.E164,
                        )
                        fb_phone_numbers.add(phone)
                    fb_phones = ", ".join(sorted(fb_phone_numbers))
                except ImportError:
                    # Fallback: simple regex for phone numbers
                    phone_pattern = re.compile(
                        r'(?:\+?\d{1,3}[-.\s]?)?\(?\d{2,4}\)?[-.\s]?\d{3,4}[-.\s]?\d{3,4}'
                    )
                    fb_phones = ", ".join(set(phone_pattern.findall(about_text)))
                except Exception as exc:
                    logger.debug("FB phone extraction failed: %s", exc)
            except Exception as exc:
                logger.debug(
                    "FB page email extraction failed for %s: %s",
                    fb_page_url, exc,
                )

        except Exception as exc:
            enrichment_error = str(exc)
            logger.warning(
                "FB enrichment failed for %s: %s", fb_page_url, exc,
            )

        finally:
            # Restore original asyncio exception handler
            try:
                loop.set_exception_handler(orig_handler)
            except Exception:
                pass
            if _own_browser:
                if browser is not None:
                    try:
                        await browser.close()
                    except Exception:
                        pass
                if p is not None:
                    try:
                        await p.stop()
                    except Exception:
                        pass
            # If shared browser, don't close it — Phase 4 wrapper handles it

        # ---- Validation gate: require at least fb_page_id to advance ----
        extra: dict[str, Any] = {
            "fb_page_id": fb_page_id or None,
            "fb_page_creation_date": fb_page_creation_date or None,
            "fb_ad_library_link": fb_ad_library_link or None,
        }
        if fb_emails_set:
            extra["emails"] = ", ".join(sorted(fb_emails_set))
        if fb_phones:
            extra["phone"] = fb_phones
        extra = {k: v for k, v in extra.items() if v is not None}

        if enrichment_error:
            self._db.update_record_status(
                session_id,
                record["store_root_url"],
                status="New",
                error_log=f"FB enrichment failed: {enrichment_error}",
            )
            return "New"
        elif not fb_page_id:
            logger.warning(
                "FB enrichment: no page_id found for %s "
                "— page not available, skipping",
                fb_page_url,
            )
            self._db.update_record_status(
                session_id,
                record["store_root_url"],
                status="Skip",
                error_log="No fb_page_id found — page not available",
            )
            return "Skip"
        else:
            self._db.update_record_status(
                session_id,
                record["store_root_url"],
                status="fb_checked",
                **extra,
            )
            logger.info(
                "FB enrichment: %s → page_id=%s created=%s",
                fb_page_url,
                fb_page_id,
                fb_page_creation_date or "?",
            )

    @staticmethod
    def _extract_fb_page_emails(text: str) -> set[str]:
        """Extract and validate email addresses from Facebook page text.

        Uses regex + ``email-validator`` for validation.
        Returns a set of validated, normalised emails.
        """
        from tools.client_hunting.store_analyzer import _EMAIL_RE, _LOW_QUALITY_LOCALPARTS, _SKIP_EMAIL_DOMAINS

        found: set[str] = set()
        for match in _EMAIL_RE.finditer(text):
            raw_email = match.group(0)
            local = raw_email.split("@")[0].lower()
            domain = raw_email.split("@")[1].lower()
            if local in _LOW_QUALITY_LOCALPARTS:
                continue
            if domain in _SKIP_EMAIL_DOMAINS:
                continue
            try:
                email_info = validate_email(raw_email, check_deliverability=False)
                found.add(email_info.normalized)
            except EmailNotValidError:
                continue
        return found

    # ------------------------------------------------------------------
    # Phase 5 — Store Qualification & Enrichment
    # ------------------------------------------------------------------

    async def _qualify_and_enrich_store(
        self, session_id: str, record: dict[str, Any]
    ) -> None:
        """Age-validate the Facebook page, then run ``StoreAnalyzer``.

        Per spec:
        * If ``fb_page_creation_date`` is set and page age > 50 days
          → status = 'Skip' + error_log.
        * Otherwise run ``StoreAnalyzer.analyze()`` and store results.
        * Status changes to ``Analyzed`` (Phase 6 advances to ``Done``).
        """
        store_root_url = record.get("store_root_url", "")
        if not store_root_url:
            return

        creation_date_str = record.get("fb_page_creation_date", "")

        # ---- Age Validation (spec lines 210-218) ----
        if creation_date_str:
            try:
                created = datetime.strptime(
                    creation_date_str, "%Y-%m-%d",
                ).date()
                age_days = (date.today() - created).days
                if age_days > PAGE_AGE_LIMIT_DAYS:
                    logger.info(
                        "Store %s: page age %d days > %d → Skip",
                        store_root_url, age_days, PAGE_AGE_LIMIT_DAYS,
                    )
                    self._db.update_record_status(
                        session_id,
                        store_root_url,
                        status="Skip",
                        error_log=(
                            f"Facebook page age {age_days} days "
                            f"exceeds {PAGE_AGE_LIMIT_DAYS}-day limit"
                        ),
                    )
                    return
            except (ValueError, TypeError):
                logger.warning(
                    "Could not parse creation date '%s' for %s "
                    "— proceeding with analysis",
                    creation_date_str, store_root_url,
                )
        else:
            logger.warning(
                "Store %s: no Facebook creation date available "
                "— proceeding without age validation",
                store_root_url,
            )

        # ---- Store Analysis (spec lines 220-258) ----
        try:
            analysis = await self._store_analyzer.analyze(
                store_root_url,
                should_stop=self._stop_event.is_set,
            )
        except Exception as exc:
            logger.warning(
                "Store analysis failed for %s: %s", store_root_url, exc,
            )
            self._db.update_record_status(
                session_id,
                store_root_url,
                status="Skip",
                error_log=f"Store analysis failed: {exc}",
            )
            return

        total_products = analysis.get("total_products", 0)
        emails = analysis.get("emails", "")
        phones = analysis.get("phones", "")
        primary_email = analysis.get("primary_email", "")
        fb_page_emails = record.get("emails", "")
        fb_page_phones = record.get("phone", "")

        # Merge Facebook emails if website didn't give enough
        if fb_page_emails:
            existing_set = set(
                e.strip() for e in emails.split(",") if e.strip()
            ) if emails else set()
            for e in fb_page_emails.split(","):
                e = e.strip()
                if e:
                    existing_set.add(e)
            emails = ", ".join(sorted(existing_set))

        # --- Merge phone numbers ---
        if fb_page_phones:
            existing_set = set(
                p.strip() for p in phones.split(",") if p.strip()
            ) if phones else set()
            for p in fb_page_phones.split(","):
                p = p.strip()
                if p:
                    existing_set.add(p)
            phones = ", ".join(sorted(existing_set))

        # Phase 5 sets "Analyzed" after successful store analysis
        self._db.update_record_status(
            session_id,
            store_root_url,
            status="Analyzed",
            total_products=total_products,
            emails=emails,
            phone=phones,
            primary_email=primary_email,
        )

        logger.info(
            "Store analysis: %s → products=%d emails=%s",
            store_root_url,
            total_products,
            emails[:60] if emails else "",
        )

    # ------------------------------------------------------------------
    # Phase 6 — Notion Lead Sync
    # ------------------------------------------------------------------

    async def _sync_to_notion(self, record: dict[str, Any]) -> None:
        """Create a Notion lead record from a qualified store record.

        Fields mapped to Notion DB schema:
            Task (title): {store_root_url} | {country_full_name}
            Status:      New Leads
            Country:     Full country name (with country code prefix)
            Store:       store_root_url
            Proposal Type: Winning Product Research
            Keyword/Niche: niche
            Emails:      emails
            Facebook Page: fb_page_url
            Total Products: total_products
            Ad Library:  fb_ad_library_link
        """
        if not NOTION_TOKEN or not NOTION_CLIENTS_HUNTING_DB:
            logger.debug("Notion not configured — skipping sync")
            return

        country_code = record.get("country", "")
        country_name = COUNTRY_NAMES.get(country_code, country_code)
        country_full_name = f"{country_code} - {country_name}" if country_code else country_name
        title = (
            f"{record.get('store_root_url', '')} | {country_full_name}"
        )

        notion_data: dict[str, Any] = {
            "lead_title": title,
            "status_select": "New Leads",
            "country_full_name": country_full_name,
            "store_root_url": record.get("store_root_url", ""),
            "proposal_type": "Winning Product Research",
            "keyword_niche": (
                ", ".join(self._db.get_record_niches(record.get("id", 0)))
                if record.get("id")
                else record.get("niche", "")
            ),
            "emails": record.get("emails", ""),
            "primary_email": record.get("primary_email", ""),
            "fb_page_url": record.get("fb_page_url", ""),
            "total_products": record.get("total_products", 0),
            "fb_ad_library_link": record.get("fb_ad_library_link", ""),
            "phone": record.get("phone", ""),
        }

        notion = NotionClient(
            token=NOTION_TOKEN,
            database_id=NOTION_CLIENTS_HUNTING_DB,
            rate_limiter=TokenBucketRateLimiter(
                rate=NOTION_RATE_LIMIT_RPS, burst=NOTION_RATE_LIMIT_BURST,
            ),
        )
        try:
            # Check for existing Notion record to avoid duplicates
            store_url = record.get("store_root_url", "")
            existing_page_id = await notion.find_existing(store_url)
            if existing_page_id:
                logger.info(
                    "Notion record already exists for %s — skipping",
                    store_url,
                )
                return
            await notion.create_record(notion_data)
            logger.info(
                "Notion lead created: %s", title,
            )
        except Exception as exc:
            # Capture Notion API response body for 4xx errors
            extra = ""
            if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
                extra = f" | body={exc.response.text[:500]}"
            logger.warning(
                "Notion sync failed for %s: %s%s",
                record.get("store_root_url", ""), exc, extra,
            )
            raise
        finally:
            await notion.close()

    # ------------------------------------------------------------------
    # Facebook date parser
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_facebook_date(date_str: str) -> str:
        """Parse a Facebook page creation date string into ``YYYY-MM-DD``.

        Handles:
        * ``"16 December 2020"`` → ``"2020-12-16"``
        * ``"19 March"`` → current year (or previous year if the date
          would be in the future).
        """
        now = datetime.now(timezone.utc).replace(tzinfo=None)

        # Try with year first
        for fmt in ("%d %B %Y", "%d %b %Y"):
            try:
                dt = datetime.strptime(date_str, fmt)
                return dt.strftime("%Y-%m-%d")
            except ValueError:
                continue

        # Try without year — use current year, stepping back if future
        for fmt in ("%d %B %Y", "%d %b %Y"):
            try:
                dt = datetime.strptime(
                    f"{date_str} {now.year}", fmt,
                )
                if dt > now:
                    dt = dt.replace(year=dt.year - 1)
                return dt.strftime("%Y-%m-%d")
            except ValueError:
                continue

        logger.warning("Could not parse Facebook date: %s", date_str)
        return ""

    # ------------------------------------------------------------------
    # URL helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _add_date_range(url: str) -> str:
        """Append ``start_date[min]`` and ``start_date[max]`` for a
        yesterday-to-today lookback.

        Matches the spec::

            start_date[min]={yesterday_date}
            start_date[max]={today_date}
        """
        from urllib.parse import urlencode, urlparse, urlunparse, parse_qs

        today = date.today()
        yesterday = today - timedelta(days=1)
        parsed = urlparse(url)
        params = parse_qs(parsed.query, keep_blank_values=True)
        params["start_date[min]"] = [yesterday.isoformat()]
        params["start_date[max]"] = [today.isoformat()]
        new_qs = urlencode(params, doseq=True)
        parsed = parsed._replace(query=new_qs)
        return urlunparse(parsed)

    # ------------------------------------------------------------------
    # Playwright check
    # ------------------------------------------------------------------

    @staticmethod
    async def _check_playwright_browsers() -> bool:
        """Verify Playwright browsers are installed.

        Returns ``True`` if chromium is available.
        """
        try:
            from playwright._impl._driver import compute_driver_executable  # noqa: F401
            # Try launching a quick browser to verify
            p = await async_playwright().start()
            try:
                chromium = p.chromium
                if chromium:
                    return True
                return False
            finally:
                await p.stop()
        except Exception as exc:
            logger.warning("Playwright browser check failed: %s", exc)
            return False

    # ------------------------------------------------------------------
    # Scheduling
    # ------------------------------------------------------------------

    def _schedule_weekly(self) -> None:
        """Schedule the next run using .env config.

        Configure via ``.env``::

            SCHEDULE_DAY=mon      # mon, tue, wed, thu, fri, sat, sun (or int 0-6)
            SCHEDULE_HOUR=22      # 0-23
            SCHEDULE_MINUTE=0     # 0-59
            TIMEZONE=Asia/Dhaka
        """
        if self._scheduler and self._scheduler.running:
            return  # Already scheduled

        self._scheduler = AsyncIOScheduler()
        try:
            tz = pytz.timezone(TIMEZONE)
        except Exception:
            logger.warning(
                "Invalid timezone %s, falling back to UTC", TIMEZONE,
            )
            tz = pytz.UTC

        day = SCHEDULE_DAY
        hour = max(0, min(23, SCHEDULE_HOUR))
        minute = max(0, min(59, SCHEDULE_MINUTE))

        self._scheduler.add_job(
            self.start,
            trigger="cron",
            day_of_week=day,
            hour=hour,
            minute=minute,
            timezone=tz,
            id="daily_client_hunting",
            replace_existing=True,
        )
        self._scheduler.start()
        logger.info(
            "Daily client hunting scheduled: %s %02d:%02d (%s)",
            day if day != "*" else "every day", hour, minute, TIMEZONE,
        )
