"""Centralized configuration — loaded from .env at import time."""
from __future__ import annotations
import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT: Path = Path(__file__).resolve().parent

# OpenCode Zen
OPENCODE_BASE_URL: str = os.getenv("OPENCODE_BASE_URL", "https://opencode.ai/zen/v1")
OPENCODE_API_KEY: str = os.getenv("OPENCODE_API_KEY", "")
OPENCODE_ZEN_MODEL: str = os.getenv("OPENCODE_ZEN_MODEL", "big-pickle")

# Naraya (byNara router)
NARAYA_BASE_URL: str = os.getenv("NARAYA_BASE_URL", "https://router.bynara.id/v1")
NARAYA_API_KEY: str = os.getenv("NARAYA_API_KEY", "")
NARAYA_MODEL: str = os.getenv("NARAYA_MODEL", "laguna-s-2.1")

# Telegram
TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID: int = int(os.getenv("TELEGRAM_CHAT_ID", "0"))

# Telegram polling / connectivity resilience
TELEGRAM_POLL_INTERVAL: float = float(os.getenv("TELEGRAM_POLL_INTERVAL", "0.0"))
TELEGRAM_POLL_TIMEOUT: int = int(os.getenv("TELEGRAM_POLL_TIMEOUT", "20"))
TELEGRAM_BOOTSTRAP_RETRIES: int = int(os.getenv("TELEGRAM_BOOTSTRAP_RETRIES", "-1"))
TELEGRAM_DROP_PENDING_UPDATES: bool = os.getenv("TELEGRAM_DROP_PENDING_UPDATES", "false").strip().lower() in {"1", "true", "yes", "on"}
TELEGRAM_CONNECT_TIMEOUT: float = float(os.getenv("TELEGRAM_CONNECT_TIMEOUT", "10.0"))
TELEGRAM_READ_TIMEOUT: float = float(os.getenv("TELEGRAM_READ_TIMEOUT", "30.0"))
TELEGRAM_WRITE_TIMEOUT: float = float(os.getenv("TELEGRAM_WRITE_TIMEOUT", "30.0"))
TELEGRAM_POOL_TIMEOUT: float = float(os.getenv("TELEGRAM_POOL_TIMEOUT", "5.0"))

# Retry/backoff for Telegram startup and polling recovery (village Wi-Fi)
#
# TELEGRAM_STARTUP_RETRIES: how many times to retry ``initialize()`` while the
# internet is down at boot. ``-1`` (default) = keep retrying forever, so the
# bot survives starting while offline and simply connects when Wi-Fi returns.
TELEGRAM_STARTUP_RETRIES: int = int(os.getenv("TELEGRAM_STARTUP_RETRIES", "-1"))
TELEGRAM_RETRY_INITIAL_SEC: float = float(os.getenv("TELEGRAM_RETRY_INITIAL_SEC", "2.0"))
TELEGRAM_RETRY_MAX_SEC: float = float(os.getenv("TELEGRAM_RETRY_MAX_SEC", "60.0"))
TELEGRAM_RETRY_JITTER: float = float(os.getenv("TELEGRAM_RETRY_JITTER", "0.2"))

# Ollama
OLLAMA_BASE_URL: str = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434")
OLLAMA_MODEL: str = os.getenv("OLLAMA_MODEL", "qwen2.5:7b-instruct-q5_K_M")

# SearXNG
SEARXNG_URL: str = os.getenv("SEARXNG_URL", "http://localhost:8888")
SEARXNG_RETRIES: int = int(os.getenv("SEARXNG_RETRIES", "4"))
SEARXNG_TIMEOUT: float = float(os.getenv("SEARXNG_TIMEOUT", "20.0"))

# Tavily
TAVILY_API_KEY: str = os.getenv("TAVILY_API_KEY", "")
TAVILY_TIMEOUT: float = float(os.getenv("TAVILY_TIMEOUT", "25.0"))

# Paths
DATA_DIR: Path = PROJECT_ROOT / "data"
ACCESS_CONTROL_DIR: Path = DATA_DIR / "access_control"
MEMORY_DIR: Path = DATA_DIR / "memory"
DATABASES_DIR: Path = DATA_DIR / "databases"

# Client Hunting
TIMEZONE: str = os.getenv("TIMEZONE", "Asia/Dhaka")
CLIENT_HUNTING_DIR: Path = DATA_DIR / "client_hunting"

# Notion
NOTION_TOKEN: str = os.getenv("NOTION_TOKEN", "")
NOTION_VERSION: str = "2022-06-28"
NOTION_PRODUCT_RESEARCH_DB: str = os.getenv("NOTION_PRODUCT_RESEARCH_DB", "")
GOOGLE_DRIVE_FOLDER_ID: str = os.getenv("GOOGLE_DRIVE_FOLDER_ID", "")
GOOGLE_CREDENTIALS_PATH: str = os.getenv("GOOGLE_CREDENTIALS_PATH", "")
GOOGLE_TOKEN_PATH: str = os.getenv("GOOGLE_TOKEN_PATH", "")
POLL_INTERVAL: int = int(os.getenv("POLL_INTERVAL", "5"))

# Notion databases. NOTION_SHOPIFY_HUNTING_DB is the authoritative LeadFlow
# board; the other three are still consumed by active JARVIS commands.
NOTION_SHOPIFY_HUNTING_DB: str = os.getenv("NOTION_SHOPIFY_HUNTING_DB", "")
NOTION_CLIENTS_HUNTING_DB: str = os.getenv("NOTION_CLIENTS_HUNTING_DB", "")
NOTION_PROJECTS_DB: str = os.getenv("NOTION_PROJECTS_DB", "")
NOTION_CLIENTS_DB: str = os.getenv("NOTION_CLIENTS_DB", "")

# Shopify Intel
SHOPIFY_REQUEST_TIMEOUT: int = int(os.getenv("SHOPIFY_REQUEST_TIMEOUT", "15"))
SHOPIFY_FILTER_DAYS: int = int(os.getenv("SHOPIFY_FILTER_DAYS", "30"))

USER_AGENTS: list[str] = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Edge/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
]
HEADERS: dict[str, str] = {"User-Agent": USER_AGENTS[0], "Accept-Language": "en-US,en;q=0.9"}
EXCLUDE_DOMAINS: set[str] = {
    "help.myshopify.com",
    "ecommerce.myshopify.com",
    "community.myshopify.com",
    "themes.myshopify.com",
    "investors.myshopify.com",
    "news.myshopify.com",
    "app.shopify.com",
}

# Social Media Content Agent
SOCIAL_MEDIA_DAYS: str = os.getenv("SOCIAL_MEDIA_DAYS", "mon,wed,fri")
SOCIAL_MEDIA_HOUR: int = int(os.getenv("SOCIAL_MEDIA_HOUR", "10"))
SOCIAL_MEDIA_MINUTE: int = int(os.getenv("SOCIAL_MEDIA_MINUTE", "0"))

LOGS_DIR: Path = PROJECT_ROOT / "logs"
