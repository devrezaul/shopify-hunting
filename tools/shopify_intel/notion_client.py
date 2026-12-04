"""Thin Notion adapter for Shopify Intel — builds Notion API properties directly."""
from __future__ import annotations

import logging
from typing import Any

import config
from tools.client_hunting.config import NOTION_TOKEN
from tools.client_hunting.notion_client import NotionClient

logger = logging.getLogger("shopify_intel.notion")

_client: NotionClient | None = None

def _get_client() -> NotionClient | None:
    global _client
    if not config.NOTION_SHOPIFY_HUNTING_DB:
        return None
    if _client is None:
            _client = NotionClient(
            token=NOTION_TOKEN,
            database_id=config.NOTION_SHOPIFY_HUNTING_DB,
        )
    return _client

async def query_shopify_hunting_db() -> set[str]:
    client = _get_client()
    if not client:
        return set()
    try:
        pages = await client.query_by_status("New Lead", page_size=100)
        pushed: set[str] = set()
        for p in pages:
            props = p.get("properties", {})
            sd = props.get("Shopify Domain", {})
            if sd.get("type") == "url":
                domain = (sd.get("url") or "").strip()
                if domain:
                    pushed.add(domain)
            elif sd.get("type") == "rich_text":
                parts = sd.get("rich_text", [])
                if parts:
                    domain = parts[0].get("plain_text", "").strip()
                    if domain:
                        pushed.add(domain)
        return pushed
    except Exception as e:
        logger.error("Failed to query Shopify Hunting DB: %s", e)
        return set()

async def create_shopify_hunting_card(lead: dict) -> dict | None:
    client = _get_client()
    if not client:
        return None

    properties = _build_shopify_properties(lead)
    if not properties:
        return None

    try:
        result = await client.create_raw_page(properties)
        logger.info("Created Notion card for %s", lead.get("domain", ""))
        return result
    except ValueError as e:
        logger.error("Notion schema mismatch for %s: %s", lead.get("domain", ""), e)
        return None
    except Exception as e:
        logger.error("Failed to create Notion card for %s: %s", lead.get("domain", ""), e)
        return None

def _build_shopify_properties(lead: dict) -> dict[str, Any]:
    props: dict[str, Any] = {}

    domain = lead.get("domain", "")
    brand = lead.get("brand", "")
    country = lead.get("country", "")
    title = f"{brand} | {domain}"
    if country:
        title += f" | {country}"

    props["Task"] = {"title": [{"text": {"content": title}}]}
    props["Status"] = {"status": {"name": "New Lead"}}

    if domain:
        props["Shopify Domain"] = {"url": domain}
    if brand:
        props["Brand"] = {"rich_text": [{"text": {"content": brand}}]}
    if country:
        props["Country"] = {"rich_text": [{"text": {"content": country}}]}
    if owner_email := lead.get("owner_email"):
        props["Owner Email"] = {"email": owner_email}

    if all_emails := lead.get("all_emails"):
        emails_str = str(all_emails)[:1997] + "..." if len(str(all_emails)) > 2000 else str(all_emails)
        props["All Emails"] = {"rich_text": [{"text": {"content": emails_str}}]}
    if product_count := lead.get("product_count"):
        props["Total Products"] = {"number": int(product_count)}
    if currency := lead.get("currency"):
        props["Currency"] = {"rich_text": [{"text": {"content": str(currency)}}]}
    if phones := lead.get("phones"):
        props["Phones"] = {"rich_text": [{"text": {"content": str(phones)}}]}
    if custom_domain := lead.get("custom_domain"):
        props["Custom Domain"] = {"rich_text": [{"text": {"content": str(custom_domain)}}]}

    return props
