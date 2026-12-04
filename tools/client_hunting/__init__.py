"""
Client Hunting Tool — Facebook Ad Library scraper, Shopify detector,
store analyzer, SQLite + Notion persister, and weekly scheduler.

Exports the primary public API:
    ClientHuntingOrchestrator, FacebookScraper, StoreAnalyzer,
    ShopifyVerifier, Notifier, ClientHuntingDB, NotionClient,
    settings, TokenBucketRateLimiter, ConnectivityMonitor
"""

from __future__ import annotations

from tools.client_hunting.config import settings
from tools.client_hunting.rate_limiter import TokenBucketRateLimiter
from tools.client_hunting.database import ClientHuntingDB
from tools.client_hunting.shopify_verifier import ShopifyVerifier
from tools.client_hunting.scraper import FacebookScraper
from tools.client_hunting.store_analyzer import StoreAnalyzer
from tools.client_hunting.notion_client import NotionClient
from tools.client_hunting.notifier import Notifier
from tools.client_hunting.orchestrator import ClientHuntingOrchestrator
from tools.client_hunting.connectivity import ConnectivityMonitor

__all__ = [
    "ClientHuntingOrchestrator",
    "FacebookScraper",
    "StoreAnalyzer",
    "ShopifyVerifier",
    "Notifier",
    "ClientHuntingDB",
    "NotionClient",
    "settings",
    "TokenBucketRateLimiter",
    "ConnectivityMonitor",
]
