"""Shopify Intel Agent — automated Shopify store discovery & scanning."""
from __future__ import annotations

import asyncio
import json
import random
import time
import traceback
from datetime import datetime
from zoneinfo import ZoneInfo

import tools.shopify_intel.db as sdb
import config
from tools.shopify_intel import discover, scanner
from tools.shopify_intel.logger import get_logger, log_error
from tools.shopify_intel.notion_client import (
    query_shopify_hunting_db,
    create_shopify_hunting_card,
)

log = get_logger("agent")

DISCOVERY_DURATION = 180
SLEEP_DURATION = 5
MAX_CYCLES = 3


class ShopifyIntelAgent:
    name = "shopify_intel"

    def __init__(self) -> None:
        sdb.init()
        sdb.reset_stuck()
        self._pushed_domains: set[str] = set()
        self._hunting = False
        self._notifier = None
        log.info("ShopifyIntelAgent initialized")

    def set_notifier(self, notifier) -> None:
        self._notifier = notifier

    async def _load_pushed_domains(self):
        if not config.NOTION_SHOPIFY_HUNTING_DB:
            log.warning("NOTION_SHOPIFY_HUNTING_DB not set — Notion push disabled")
            return
        self._pushed_domains = await query_shopify_hunting_db()
        log.info("Loaded %d already-pushed domains from Notion", len(self._pushed_domains))

    async def _push_to_notion(self, lead: dict):
        if not config.NOTION_SHOPIFY_HUNTING_DB:
            return
        domain = lead.get("domain", "")
        if not domain or domain in self._pushed_domains:
            return
        result = await create_shopify_hunting_card(lead)
        if result and "id" in result:
            self._pushed_domains.add(domain)
            log.info("Pushed %s to Notion", domain)
        else:
            log.warning("Failed to push %s to Notion", domain)

    async def run_discovery(self, duration: int = DISCOVERY_DURATION) -> dict:
        log.info("Starting discovery for %d seconds", duration)
        try:
            stats = await asyncio.to_thread(discover.run_batch, duration)
            log.info("Discovery complete: %s", stats)
            return stats
        except Exception as e:
            log_error(log, "Discovery batch failed", e)
            return {"found": 0, "added": 0, "old": 0, "dup": 0, "errors": 0}

    async def scan_domain(self, domain: str, source: str = "", launch_date: str = "") -> dict:
        log.info("Scanning %s (source=%s)", domain, source)
        sdb.init()
        if not sdb.is_known(domain):
            sdb.insert(domain, source, launch_date)
        else:
            status = sdb.get_status(domain)
            if status == "done":
                log.warning("%s already scanned (done), skipping", domain)
                return {"error": f"Domain {domain} already scanned."}
        sdb.mark(domain, "scanning")

        try:
            lead, status, raw_data = await asyncio.to_thread(
                scanner.scan_store, domain, source, launch_date
            )
            if not lead:
                sdb.mark(domain, "skipped", store_data=str({"reason": status}))
                log.warning("%s skipped: %s", domain, status)
                return {"error": f"Scan failed: {status}"}
        except Exception as e:
            sdb.mark(domain, "error")
            log_error(log, f"Scan crashed for {domain}", e)
            return {"error": f"Scan error: {e}"}

        try:
            scan_hash = sdb.compute_hash(
                domain,
                raw_data.get("products", []),
                raw_data.get("meta", {}),
                len(raw_data.get("pages", [])),
            )
            sdb.mark_done(
                domain,
                brand=lead.get("brand", ""),
                owner_email=lead.get("owner_email", ""),
                all_emails=lead.get("all_emails", ""),
                product_count=lead.get("product_count", 0),
                scan_hash=scan_hash,
                store_data=json.dumps(lead),
            )
            log.info("%s scan complete and saved", domain)
        except Exception as e:
            log_error(log, f"DB save failed for {domain}", e)
            return {"error": f"DB save error: {e}"}

        await self._push_to_notion(lead)
        return {"lead": lead}

    async def status(self) -> str:
        stats = sdb.queue_stats()
        total = sdb.total_count()
        done = sdb.done_count()
        return (
            f"Store Database\n"
            f"Total: {total}\n"
            f"  pending: {stats.get('pending', 0)}\n"
            f"  scanning: {stats.get('scanning', 0)}\n"
            f"  done: {done}\n"
            f"  skipped: {stats.get('skipped', 0)}\n"
            f"  error: {stats.get('error', 0)}"
        )

    async def handle_command(self, args: str) -> str:
        args = args.strip().split()
        if args and args[0] == "status":
            return await self.status()
        if self._hunting:
            return "Hunting cycle already running!"
        batch_timestamp = datetime.now(ZoneInfo(config.TIMEZONE)).strftime("%Y-%m-%d_%H-%M-%S")
        asyncio.create_task(self._hunting_cycle(batch_timestamp))
        pending_count = sdb.pending_count()
        if pending_count:
            return f"Shopify Hunting started! {pending_count} pending stores from previous run will be processed first, then {MAX_CYCLES} cycles (3m discover + 5s sleep each)."
        return f"Shopify Hunting started! {MAX_CYCLES} cycles, 3 min discover + 5 min sleep each."

    async def _send(self, text: str):
        if not self._notifier:
            return
        for i in range(0, len(text), 4000):
            await self._notifier.send_message(text[i:i + 4000])

    async def _hunting_cycle(self, batch_timestamp: str):
        self._hunting = True
        total_discovered = 0
        total_added = 0
        total_scanned = 0
        total_errors = 0
        total_skipped = 0
        start_time = time.time()

        try:
            await asyncio.wait_for(self._load_pushed_domains(), timeout=15.0)
        except asyncio.TimeoutError:
            log.warning("Notion query timed out — continuing with empty pushed set")
        except Exception as e:
            log_error(log, "Failed to load pushed domains from Notion", e)

        try:
            pending_before = sdb.pending_count()
            if pending_before > 0:
                msg = f"Pre-processing {pending_before} pending stores from previous run..."
                log.info(msg)
                await self._send(msg)
                while True:
                    item = sdb.pop_next()
                    if not item:
                        break
                    domain, source, launch_date = item
                    result = await self.scan_domain(domain, source, launch_date)
                    await asyncio.sleep(5 + random.uniform(0, 3))
                    if "error" in result:
                        err = result["error"]
                        if "already scanned" in err:
                            pass
                        elif "failed" in err or "Scan error" in err or "DB save error" in err:
                            total_skipped += 1 if "failed" in err else 0
                            total_errors += 1 if "Scan error" in err or "DB save error" in err else 0
                        else:
                            total_errors += 1
                    else:
                        total_scanned += 1
                await self._send(
                    f"Pre-processed: {sdb.done_count()} done in DB. Starting {MAX_CYCLES} cycles..."
                )

            for cycle in range(1, MAX_CYCLES + 1):
                msg = f"Cycle {cycle}/{MAX_CYCLES}: discovering for {DISCOVERY_DURATION // 60} min..."
                log.info(msg)
                await self._send(msg)

                stats = await self.run_discovery(DISCOVERY_DURATION)
                total_discovered += stats.get("found", 0)
                total_added += stats.get("added", 0)

                msg = f"Cycle {cycle}: discovery done, found {stats.get('found', 0)} stores. Processing pending..."
                log.info(msg)
                await self._send(msg)

                while True:
                    item = sdb.pop_next()
                    if not item:
                        break
                    domain, source, launch_date = item
                    result = await self.scan_domain(domain, source, launch_date)
                    await asyncio.sleep(5 + random.uniform(0, 3))
                    if "error" in result:
                        err = result["error"]
                        if "already scanned" in err:
                            pass
                        elif "failed" in err or "Scan error" in err or "DB save error" in err:
                            total_skipped += 1 if "failed" in err else 0
                            total_errors += 1 if "Scan error" in err or "DB save error" in err else 0
                        else:
                            total_errors += 1
                    else:
                        total_scanned += 1

                done_now = sdb.done_count()
                await self._send(
                    f"Cycle {cycle} done: {total_scanned} scanned, {done_now} total in DB."
                )

                if cycle < MAX_CYCLES:
                    msg = f"Sleeping {SLEEP_DURATION // 60} min before next cycle..."
                    log.info(msg)
                    await self._send(msg)
                    await asyncio.sleep(SLEEP_DURATION)

        except asyncio.CancelledError:
            log.info("Hunting cycle cancelled")
        except Exception as e:
            log_error(log, "Hunting cycle crashed", e)
            await self._send(f"Hunting cycle crashed: {e}")
            print(traceback.format_exc())
        finally:
            self._hunting = False
            elapsed = round(time.time() - start_time)
            h, m, s = elapsed // 3600, (elapsed % 3600) // 60, elapsed % 60

            summary_lines = [
                "Shopify Hunting Complete",
                f"Cycles: {MAX_CYCLES}",
                f"Discovered: {total_discovered} total, {total_added} new",
                f"Scanned: {total_scanned}",
                f"Skipped: {total_skipped} | Errors: {total_errors}",
                f"Pushed to Notion: {len(self._pushed_domains)}",
                f"Total in DB: {sdb.total_count()}",
                f"Duration: {h}h {m}m {s}s",
            ]

            summary = "\n".join(summary_lines)
            await self._send(summary)
