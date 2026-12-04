"""One-shot GitHub Actions runner for unchanged shopify_intel."""
from __future__ import annotations

import asyncio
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


def main() -> int:
    asyncio.run(run_once())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
