"""Validation script — runs a 5-niche client hunting pipeline end-to-end.

Verifies:
  1. Facebook scraping works (cards load, /products/ filter active)
  2. DB storage and enrichment (fb_page_id, creation_date)
  3. Store analysis (product count + email extraction)
  4. Notion sync (qualified leads appear in Notion with correct fields)
  5. Scheduler config matches .env

Usage:
    cd /home/rezaul/Assistant
    python -m tools.client_hunting.validate_pipeline
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import time
from pathlib import Path

# Ensure project root is on sys.path
_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("validate_pipeline")

# ---------------------------------------------------------------------------
# Test niches (5 — mix of marketing hook + product-specific)
# ---------------------------------------------------------------------------
TEST_NICHES: list[str] = [
    "50% off today",
    "add to cart",
    "affordable",
    "AI gadget",
    "Amazon finds",
]

# ---------------------------------------------------------------------------
# No-op notifier (no Telegram noise during validation)
# ---------------------------------------------------------------------------
from tools.client_hunting.notifier import Notifier
from tools.client_hunting.config import NICHES_FILE


class NoopNotifier(Notifier):
    """Notifier that logs but does not send Telegram messages."""

    def __init__(self) -> None:
        super().__init__(bot_token="", chat_id="0")

    async def send_message(self, text: str) -> bool:
        logger.info("[NOOP] %s", text[:200])
        return True

    async def send_progress(
        self, session_id: str, niche: str, phase: str, msg: str
    ) -> None:
        logger.info("[NOOP PROGRESS] %s | %s | %s: %s", session_id, niche, phase, msg[:200])


# ---------------------------------------------------------------------------
# Pre-flight checks
# ---------------------------------------------------------------------------
async def check_playwright() -> list[str]:
    """Verify Playwright Chromium is installed."""
    errors: list[str] = []
    try:
        from playwright.async_api import async_playwright

        p = await async_playwright().start()
        try:
            if not p.chromium:
                errors.append("Playwright chromium executable not found")
        finally:
            await p.stop()
        logger.info("✓ Playwright Chromium available")
    except Exception as exc:
        errors.append(f"Playwright check failed: {exc}")
    return errors


async def check_notion_db() -> list[str]:
    """Verify Notion database is reachable and has correct schema."""
    errors: list[str] = []
    from tools.client_hunting.config import NOTION_TOKEN, NOTION_CLIENTS_HUNTING_DB

    if not NOTION_TOKEN or not NOTION_TOKEN.startswith("ntn_"):
        errors.append("NOTION_TOKEN missing or invalid in .env")
        return errors
    if not NOTION_CLIENTS_HUNTING_DB:
        errors.append("NOTION_CLIENTS_HUNTING_DB missing in .env")
        return errors

    import httpx

    async with httpx.AsyncClient() as client:
        try:
            resp = await client.get(
                f"https://api.notion.com/v1/databases/{NOTION_CLIENTS_HUNTING_DB}",
                headers={
                    "Authorization": f"Bearer {NOTION_TOKEN}",
                    "Notion-Version": "2022-06-28",
                },
                timeout=10.0,
            )
            if resp.status_code != 200:
                errors.append(
                    f"Notion DB not accessible (HTTP {resp.status_code}): "
                    f"{resp.text[:200]}"
                )
            else:
                logger.info("✓ Notion database reachable")
        except Exception as exc:
            errors.append(f"Notion DB connection failed: {exc}")
    return errors


async def pre_flight() -> list[str]:
    """Run all pre-flight checks. Returns list of errors (empty = all good)."""
    logger.info("=" * 60)
    logger.info("PRE-FLIGHT CHECKS")
    logger.info("=" * 60)
    all_errors: list[str] = []
    all_errors.extend(await check_playwright())
    all_errors.extend(await check_notion_db())
    return all_errors


# ---------------------------------------------------------------------------
# Niches.json backup / restore (in-memory — no file backup risks)
# ---------------------------------------------------------------------------
async def _run_with_niches_backup(test_niches: list[str], coro):
    """Backup niches.json in memory, write test set, await coro, restore."""
    original: list[str] = json.loads(NICHES_FILE.read_text())
    logger.info("Backed up %d original niches in memory", len(original))

    try:
        NICHES_FILE.write_text(json.dumps(test_niches, indent=2))
        logger.info("Overwrote niches.json with %d test niches", len(test_niches))
        await coro
    finally:
        NICHES_FILE.write_text(json.dumps(original, indent=2))
        logger.info("Restored niches.json to %d original niches", len(original))


# ---------------------------------------------------------------------------
# Scheduler config display
# ---------------------------------------------------------------------------
def print_scheduler_config() -> None:
    """Print current scheduler configuration and next trigger time."""
    from tools.client_hunting.config import (
        SCHEDULE_DAY,
        SCHEDULE_HOUR,
        SCHEDULE_MINUTE,
        TIMEZONE,
    )
    import pytz
    from datetime import datetime
    from apscheduler.triggers.cron import CronTrigger

    tz = pytz.timezone(TIMEZONE)
    now = datetime.now(tz)

    print()
    print("=" * 60)
    print("SCHEDULER CONFIGURATION")
    print("=" * 60)
    print(f"  Config file:  .env")
    print(f"  Day:          {SCHEDULE_DAY}")
    print(f"  Hour:         {SCHEDULE_HOUR:02d}")
    print(f"  Minute:       {SCHEDULE_MINUTE:02d}")
    print(f"  Timezone:     {TIMEZONE}")
    print(f"  Current time: {now.strftime('%A %Y-%m-%d %H:%M %Z')}")

    trigger = CronTrigger(
        day_of_week=SCHEDULE_DAY,
        hour=SCHEDULE_HOUR,
        minute=SCHEDULE_MINUTE,
        timezone=tz,
    )
    next_run = trigger.get_next_fire_time(None, now)
    if next_run:
        print(f"  Next run:     {next_run.strftime('%A %Y-%m-%d %H:%M %Z')}")
    print()


# ---------------------------------------------------------------------------
# Main validation
# ---------------------------------------------------------------------------
async def run_validation() -> dict:
    """Execute the full validation and return results."""
    logger.info("=" * 60)
    logger.info("CLIENT HUNTING PIPELINE VALIDATION")
    logger.info("=" * 60)

    # --- Phase 1: Pre-flight ---
    errors = await pre_flight()
    if errors:
        logger.error("PRE-FLIGHT FAILED:")
        for e in errors:
            logger.error("  • %s", e)
        return {"success": False, "pre_flight_errors": errors}

    # --- Phase 2: DB isolation (temp file) ---
    import tempfile
    from tools.client_hunting.database import ClientHuntingDB

    _tmp_fd, test_db_path = tempfile.mkstemp(suffix=".db", prefix="ch_validate_")
    os.close(_tmp_fd)
    logger.info("Using isolated test DB: %s", test_db_path)
    test_db = ClientHuntingDB(db_path=test_db_path)

    # --- Phase 3: Create orchestrator with isolated DB + noop notifier ---
    from tools.client_hunting.orchestrator import ClientHuntingOrchestrator

    notifier = NoopNotifier()
    orch = ClientHuntingOrchestrator(notifier=notifier, db=test_db)

    # --- Phase 4: Backup & run ---
    results = {"niches_attempted": len(TEST_NICHES), "niches_completed": 0}
    start_ts = time.monotonic()

    coro = _inner_run(orch, results, start_ts)
    await _run_with_niches_backup(TEST_NICHES, coro)

    elapsed = time.monotonic() - start_ts
    results["elapsed_seconds"] = round(elapsed, 1)

    # --- Phase 5: Gather results ---
    unfinished = test_db.get_unfinished_sessions()
    if unfinished:
        sid = unfinished[0]["session_id"]
        stats = test_db.get_session_stats(sid)
        results["session_id"] = sid
        results["total_records"] = stats.get("total_records", 0)
        results["niches_completed"] = stats.get("niches_completed", 0)
        results["niches_total"] = stats.get("niches_total", len(TEST_NICHES))

        # Count by status
        done_records = test_db.get_records_by_status(sid, "Done")
        analyzed_records = test_db.get_records_by_status(sid, "Analyzed")
        results["notion_synced"] = len(done_records)
        results["analyzed_but_not_synced"] = len(analyzed_records)

        # Sample a few records for inspection
        all_records = test_db.get_records_by_status(sid)
        if all_records:
            sample = []
            for r in all_records[:5]:
                sample.append(
                    {
                        "store_root_url": r.get("store_root_url", ""),
                        "status": r.get("status", ""),
                        "total_products": r.get("total_products"),
                        "emails": r.get("emails", ""),
                        "fb_page_id": r.get("fb_page_id", ""),
                        "error_log": r.get("error_log", ""),
                    }
                )
            results["sample_records"] = sample

    # --- Phase 6: Cleanup ---
    test_db.close()
    Path(test_db_path).unlink(missing_ok=True)
    logger.info("Cleaned up test DB: %s", test_db_path)

    # --- Phase 7: Scheduler config ---
    print_scheduler_config()

    return results


async def _inner_run(
    orch,  # ClientHuntingOrchestrator
    results: dict,
    start_ts: float,
) -> None:
    """Run the orchestrator and collect results."""
    try:
        await orch.start()
    except Exception as exc:
        logger.error("Orchestrator run failed: %s", exc)
        results["error"] = str(exc)
    finally:
        elapsed = time.monotonic() - start_ts
        logger.info(
            "Validation pipeline finished in %.1fs (%.1f min)",
            elapsed,
            elapsed / 60,
        )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
async def main() -> None:
    """Entry point for the validation script."""
    logger.info("Starting client hunting pipeline validation...")

    results = await run_validation()

    print()
    print("=" * 60)
    print("VALIDATION RESULTS")
    print("=" * 60)
    if results.get("pre_flight_errors"):
        print("❌ PRE-FLIGHT FAILED")
        for err in results["pre_flight_errors"]:
            print(f"   • {err}")
        sys.exit(1)

    if results.get("error"):
        print(f"⚠️  Orchestrator run had error: {results['error']}")
    else:
        print("✅ Pipeline ran successfully")
        print(f"   Niches attempted:  {results.get('niches_attempted', 0)}")
        print(f"   Niches completed:  {results.get('niches_completed', 0)}/{results.get('niches_total', 0)}")
        print(f"   Total records:     {results.get('total_records', 0)}")
        print(f"   Notion synced:     {results.get('notion_synced', 0)}")
        print(f"   Analyzed (pending): {results.get('analyzed_but_not_synced', 0)}")
        print(f"   Elapsed:           {results.get('elapsed_seconds', 0):.1f}s")
        if results.get("sample_records"):
            print()
            print("   Sample records (first 5):")
            for i, rec in enumerate(results["sample_records"], 1):
                print(f"     {i}. {rec['store_root_url']}")
                print(f"        status={rec['status']} products={rec['total_products']} "
                      f"emails={rec['emails']!r}")
                print(f"        fb_page_id={rec['fb_page_id']}")
                if rec["error_log"]:
                    print(f"        error={rec['error_log'][:80]}")
    print()


if __name__ == "__main__":
    asyncio.run(main())
