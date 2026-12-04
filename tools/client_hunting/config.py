"""Client hunting configuration from .env."""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
CLIENT_HUNTING_DIR: Path = (
    Path(__file__).resolve().parent.parent.parent / "data" / "client_hunting"
)
CLIENT_HUNTING_DIR.mkdir(parents=True, exist_ok=True)

# Per spec: database lives under /data/databases/
DB_DIR: Path = (
    Path(__file__).resolve().parent.parent.parent / "data" / "databases"
)
DB_DIR.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------------------
# Notion
# ---------------------------------------------------------------------------
NOTION_TOKEN: str = os.getenv("NOTION_TOKEN", "")
NOTION_CLIENTS_HUNTING_DB: str = os.getenv("NOTION_CLIENTS_HUNTING_DB", "")

# ---------------------------------------------------------------------------
# Telegram (for proactive notifications)
# ---------------------------------------------------------------------------
TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID: int = int(os.getenv("TELEGRAM_CHAT_ID", "0"))

# ---------------------------------------------------------------------------
# Scheduling
# ---------------------------------------------------------------------------
TIMEZONE: str = os.getenv("TIMEZONE", "Asia/Dhaka")
SCHEDULE_DAY: str = os.getenv("SCHEDULE_DAY", "mon").lower().strip()
SCHEDULE_HOUR: int = int(os.getenv("SCHEDULE_HOUR", "22"))
SCHEDULE_MINUTE: int = int(os.getenv("SCHEDULE_MINUTE", "0"))

# ---------------------------------------------------------------------------
# Browser
# ---------------------------------------------------------------------------
PLAYWRIGHT_HEADLESS: bool = os.getenv("PLAYWRIGHT_HEADLESS", "true").lower() in ("true", "1", "yes")

# ---------------------------------------------------------------------------
# Timeouts
# ---------------------------------------------------------------------------
PAGE_NAV_TIMEOUT: int = int(os.getenv("PAGE_NAV_TIMEOUT", "0"))
PAGE_SCROLL_TIMEOUT: int = int(os.getenv("PAGE_SCROLL_TIMEOUT", "0"))

# ---------------------------------------------------------------------------
# Rate limiting
# ---------------------------------------------------------------------------
NOTION_RATE_LIMIT_RPS: float = 3.0  # Notion max 3 req/s
NOTION_RATE_LIMIT_BURST: int = int(os.getenv("NOTION_RATE_LIMIT_BURST", "1"))

# ---------------------------------------------------------------------------
# Data files
# ---------------------------------------------------------------------------
NICHES_FILE: Path = CLIENT_HUNTING_DIR / "niches.json"
COUNTRIES_FILE: Path = CLIENT_HUNTING_DIR / "countries.json"
DB_PATH: Path = DB_DIR / "client_hunting.db"

# ---------------------------------------------------------------------------
# Log file
# ---------------------------------------------------------------------------
LOGS_DIR: Path = (
    Path(__file__).resolve().parent.parent.parent / "logs"
)
CLIENT_HUNTING_LOG_PATH: Path = LOGS_DIR / "client_hunting.log"

# ---------------------------------------------------------------------------
# Convenience namespace
# ---------------------------------------------------------------------------
settings = type(
    "Settings",
    (),
    {
        "CLIENT_HUNTING_DIR": CLIENT_HUNTING_DIR,
        "NOTION_TOKEN": NOTION_TOKEN,
        "NOTION_CLIENTS_HUNTING_DB": NOTION_CLIENTS_HUNTING_DB,
        "TELEGRAM_BOT_TOKEN": TELEGRAM_BOT_TOKEN,
        "TELEGRAM_CHAT_ID": TELEGRAM_CHAT_ID,
        "TIMEZONE": TIMEZONE,
        "SCHEDULE_DAY": SCHEDULE_DAY,
        "SCHEDULE_HOUR": SCHEDULE_HOUR,
        "SCHEDULE_MINUTE": SCHEDULE_MINUTE,
        "PLAYWRIGHT_HEADLESS": PLAYWRIGHT_HEADLESS,
        "PAGE_NAV_TIMEOUT": PAGE_NAV_TIMEOUT,
        "PAGE_SCROLL_TIMEOUT": PAGE_SCROLL_TIMEOUT,
        "NOTION_RATE_LIMIT_RPS": NOTION_RATE_LIMIT_RPS,
        "NOTION_RATE_LIMIT_BURST": NOTION_RATE_LIMIT_BURST,
        "NICHES_FILE": NICHES_FILE,
        "COUNTRIES_FILE": COUNTRIES_FILE,
        "DB_PATH": DB_PATH,
        "CLIENT_HUNTING_LOG_PATH": CLIENT_HUNTING_LOG_PATH,
    },
)  # type: ignore
