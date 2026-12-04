"""One-shot GitHub Actions runner for unchanged shopify_intel."""
from __future__ import annotations

import asyncio
import logging
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

import config
from agents.shopify_intel_agent.agent import ShopifyIntelAgent
from tools.shopify_intel import db as sdb


async def run_once() -> None:
    """Run one full ShopifyIntelAgent hunting cycle to completion."""
    agent = ShopifyIntelAgent()
    sdb.reset_stuck()
    timestamp = datetime.now(ZoneInfo(config.TIMEZONE or "Asia/Dhaka")).strftime(
        "%Y-%m-%d_%H-%M-%S"
    )
    await agent._hunting_cycle(timestamp)


def _configure_stdout_logging() -> None:
    """Make shopify_intel file-only logs visible in GitHub Actions output."""
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        force=True,
    )


def main() -> int:
    _configure_stdout_logging()
    asyncio.run(run_once())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
