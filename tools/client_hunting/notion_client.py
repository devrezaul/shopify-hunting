"""Notion API integration for client hunting records."""
from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

from tools.client_hunting.config import (
    NOTION_TOKEN,
    NOTION_CLIENTS_HUNTING_DB,
    NOTION_RATE_LIMIT_RPS,
    NOTION_RATE_LIMIT_BURST,
)
from tools.client_hunting.rate_limiter import TokenBucketRateLimiter

logger = logging.getLogger(__name__)

class NotionClient:
    """Create, update, and query Notion database pages.

    Uses the official Notion API with rate limiting (max 3 req/s).
    """

    API_BASE = "https://api.notion.com/v1"
    VERSION = "2022-06-28"

    def __init__(
        self,
        token: str | None = None,
        database_id: str | None = None,
        rate_limiter: TokenBucketRateLimiter | None = None,
    ) -> None:
        self._token = token or NOTION_TOKEN
        self._db_id = database_id or NOTION_CLIENTS_HUNTING_DB
        self._rate_limiter = rate_limiter or TokenBucketRateLimiter(
            rate=NOTION_RATE_LIMIT_RPS, burst=NOTION_RATE_LIMIT_BURST
        )
        self._client: httpx.AsyncClient | None = None

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self.API_BASE,
                headers={
                    "Authorization": f"Bearer {self._token}",
                    "Notion-Version": self.VERSION,
                    "Content-Type": "application/json",
                },
                timeout=httpx.Timeout(15.0),
            )
        return self._client

    async def _request_with_retry(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        max_retries: int = 3,
    ) -> httpx.Response:
        """Make a Notion API request with exponential backoff on 429.

        Parameters
        ----------
        method:
            HTTP method (``"GET"``, ``"POST"``, ``"PATCH"``, etc.).
        path:
            API path (e.g. ``"/pages"``).
        body:
            Optional JSON body.
        max_retries:
            Maximum number of retries on 429 (default 3).

        Returns
        -------
        The HTTPX response on success.

        Raises
        ------
        httpx.HTTPStatusError
            If the response status is an error after all retries.
        """
        for attempt in range(max_retries + 1):
            await self._rate_limiter.acquire()
            client = await self._get_client()
            try:
                resp = await client.request(method, path, json=body)
                if resp.status_code == 429:
                    retry_after = int(
                        resp.headers.get("Retry-After", str(2 ** attempt + 1))
                    )
                    logger.warning(
                        "Notion 429 on %s %s — retrying in %ds",
                        method, path, retry_after,
                    )
                    await asyncio.sleep(retry_after)
                    continue
                resp.raise_for_status()
                return resp
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 429 and attempt < max_retries:
                    retry_after = int(
                        exc.response.headers.get("Retry-After", str(2 ** attempt + 1))
                    )
                    logger.warning(
                        "Notion 429 on %s %s — retrying in %ds",
                        method, path, retry_after,
                    )
                    await asyncio.sleep(retry_after)
                    continue
                # Log the Notion API response body on 4xx errors for debugging
                if 400 <= exc.response.status_code < 500:
                    logger.warning(
                        "Notion API error (status=%s): %s",
                        exc.response.status_code,
                        exc.response.text[:500],
                    )
                raise
        raise httpx.HTTPStatusError(
            f"Max retries exhausted for {method} {path}",
            request=None,  # type: ignore
            response=None,  # type: ignore
        )

    async def create_record(self, data: dict[str, Any]) -> dict[str, Any]:
        """Create a new page in the Notion database.

        Parameters
        ----------
        data:
            Flat dict with pipeline keys:

            * ``store_root_url`` (str)
            * ``country`` (str, 2-letter code like ``"US"``)
            * ``niche`` (str)
            * ``emails`` (str, comma-separated)
            * ``fb_page_url`` (str)
            * ``total_products`` (int)
            * ``fb_ad_library_link`` (str)

        Returns
        -------
        The raw Notion API response.
        """
        properties = self._build_properties(data)
        # Validate property names against Notion DB schema
        unknown = await self.validate_properties(properties)
        if unknown:
            logger.error(
                "Aborting Notion create for %s — %d unknown property name(s): %s",
                data.get("store_root_url", ""), len(unknown), ", ".join(unknown),
            )
            raise ValueError(
                f"Unknown Notion property name(s): {', '.join(unknown)}. "
                f"Fix _build_properties or the Notion DB schema."
            )
        body = {
            "parent": {"database_id": self._db_id},
            "properties": properties,
        }
        resp = await self._request_with_retry("POST", "/pages", body=body)
        result = resp.json()
        logger.info("Notion record created: %s", data.get("store_root_url", ""))
        return result

    async def update_record(
        self, page_id: str, data: dict[str, Any]
    ) -> dict[str, Any]:
        """Update an existing Notion page.

        Parameters
        ----------
        page_id:
            The Notion page ID to update.
        data:
            Flat dict of fields to update (same keys as ``create_record``).

        Returns
        -------
        The raw Notion API response.
        """
        properties = self._build_properties(data)
        # Validate property names against Notion DB schema
        unknown = await self.validate_properties(properties)
        if unknown:
            logger.error(
                "Aborting Notion update for %s — %d unknown property name(s): %s",
                page_id, len(unknown), ", ".join(unknown),
            )
            raise ValueError(
                f"Unknown Notion property name(s): {', '.join(unknown)}. "
                f"Fix _build_properties or the Notion DB schema."
            )
        body = {"properties": properties}
        resp = await self._request_with_retry("PATCH", f"/pages/{page_id}", body=body)
        result = resp.json()
        logger.info("Notion record updated: %s", page_id)
        return result

    async def delete_record(self, page_id: str) -> bool:
        """Archive (delete) a Notion page.

        Parameters
        ----------
        page_id:
            The Notion page ID to archive.

        Returns
        -------
        ``True`` if the deletion succeeded, ``False`` otherwise.
        """
        body = {"archived": True}
        try:
            resp = await self._request_with_retry("PATCH", f"/pages/{page_id}", body=body)
            resp.raise_for_status()
            logger.info("Notion record archived: %s", page_id)
            return True
        except httpx.HTTPStatusError as exc:
            logger.error(
                "Notion archive failed (status=%s) for page %s: %s",
                exc.response.status_code,
                page_id,
                exc.response.text[:500],
            )
            return False

    async def find_existing(self, url: str) -> str | None:
        """Search for an existing record by store URL.

        Parameters
        ----------
        url:
            The store URL to look up (``store_root_url``).

        Returns
        -------
        The Notion page ID if found, else ``None``.
        """
        body = {
            "filter": {
                "property": "Store",
                "url": {"equals": url},
            },
            "page_size": 1,
        }
        try:
            resp = await self._request_with_retry(
                "POST", f"/databases/{self._db_id}/query", body=body,
            )
            result = resp.json()
            results = result.get("results", [])
            if results:
                page = results[0]
                if page.get("archived", False):
                    return None
                return page["id"]
            return None
        except httpx.HTTPStatusError as exc:
            logger.error(
                "Notion query failed (status=%s): %s",
                exc.response.status_code,
                exc.response.text[:300],
            )
            return None

    async def query_by_status(
        self, status_name: str, page_size: int = 100,
    ) -> list[dict[str, Any]]:
        """Query Notion database pages whose Status property matches *status_name*.

        Handles pagination automatically (Notion max ``page_size`` is 100).

        Parameters
        ----------
        status_name:
            The exact status value to match (e.g. ``"New Leads"``).
        page_size:
            Results per page (max 100).

        Returns
        -------
        List of page dicts, each with at least ``id`` and ``properties`` keys.
        """
        all_results: list[dict[str, Any]] = []
        cursor: str | None = None

        while True:
            body: dict[str, Any] = {
                "filter": {
                    "property": "Status",
                    "status": {"equals": status_name},
                },
                "page_size": min(page_size, 100),
            }
            if cursor:
                body["start_cursor"] = cursor

            try:
                resp = await self._request_with_retry(
                    "POST", f"/databases/{self._db_id}/query", body=body,
                )
                result = resp.json()
                all_results.extend(result.get("results", []))

                if not result.get("has_more"):
                    break
                cursor = result.get("next_cursor")
            except httpx.HTTPStatusError as exc:
                logger.error(
                    "Notion query_by_status failed (status=%s): %s",
                    exc.response.status_code, exc.response.text[:300],
                )
                break

        logger.info(
            "Notion query_by_status(%r) returned %d pages",
            status_name, len(all_results),
        )
        return all_results

    # ------------------------------------------------------------------
    # Database schema introspection
    # ------------------------------------------------------------------

    _schema_cache: dict[str, Any] | None = None

    async def get_database_schema(self) -> dict[str, Any]:
        """Fetch the Notion database metadata (property schema).

        Caches the result in memory for the lifetime of this client instance.

        Returns
        -------
        A dict of ``{property_name: property_metadata}`` from the Notion API.
        """
        if self._schema_cache is not None:
            return self._schema_cache

        try:
            resp = await self._request_with_retry(
                "GET", f"/databases/{self._db_id}",
            )
            data = resp.json()
            self._schema_cache = data.get("properties", {})
            return self._schema_cache
        except httpx.HTTPStatusError as exc:
            logger.error(
                "Notion get_database_schema failed (status=%s): %s",
                exc.response.status_code, exc.response.text[:300],
            )
            return {}

    async def validate_properties(
        self, properties: dict[str, Any],
    ) -> list[str]:
        """Check property names against the live Notion database schema.

        Parameters
        ----------
        properties:
            The property dict to validate (same format as ``_build_properties``).

        Returns
        -------
        A list of property names that do NOT exist in the Notion database.
        """
        schema = await self.get_database_schema()
        if not schema:
            return []  # Can't validate — no schema fetched
        unknown: list[str] = []
        for prop_name in properties:
            if prop_name not in schema:
                unknown.append(prop_name)
                logger.warning(
                    "Notion property %r NOT FOUND in database schema. "
                    "Available properties: %s",
                    prop_name,
                    ", ".join(sorted(schema.keys())),
                )
        return unknown

    # ------------------------------------------------------------------
    # Property builders
    # ------------------------------------------------------------------

    def _build_properties(self, data: dict[str, Any]) -> dict[str, Any]:
        """Map flat dict keys to Notion property types.

        Supports both the legacy (pre-2025) and new (client-hunting v2)
        field schemas.  New fields take precedence when present.
        """
        properties: dict[str, Any] = {}

        # --- New schema (client-hunting v2) mappings ---

        # lead_title -> title (Phase 6 Notion lead)
        if "lead_title" in data and data["lead_title"]:
            properties["Task"] = {
                "title": [{"text": {"content": str(data["lead_title"])}}]
            }

        # status_select -> status (native Notion status type)
        if "status_select" in data and data["status_select"]:
            properties["Status"] = {
                "status": {"name": str(data["status_select"])}
            }

        # country_full_name -> rich_text
        if "country_full_name" in data and data["country_full_name"]:
            properties["Country"] = {
                "rich_text": [{"text": {"content": str(data["country_full_name"])}}]
            }

        # store_root_url -> url
        if "store_root_url" in data and data["store_root_url"]:
            properties["Store"] = {
                "url": str(data["store_root_url"])
            }

        # proposal_type -> select
        if "proposal_type" in data and data["proposal_type"]:
            properties["Proposal Type"] = {
                "select": {"name": str(data["proposal_type"])}
            }

        # keyword_niche -> rich_text
        if "keyword_niche" in data and data["keyword_niche"]:
            properties["Keyword/Niche"] = {
                "rich_text": [{"text": {"content": str(data["keyword_niche"])}}]
            }

        # emails -> rich_text (Notion limit: 2000 chars for rich_text)
        if "emails" in data and data["emails"]:
            emails_str = str(data["emails"])
            if len(emails_str) > 2000:
                logger.warning(
                    "Truncating emails field from %d to 2000 chars",
                    len(emails_str),
                )
                emails_str = emails_str[:1997] + "..."
            properties["Emails"] = {
                "rich_text": [{"text": {"content": emails_str}}]
            }

        # fb_page_url -> url
        if "fb_page_url" in data and data["fb_page_url"]:
            properties["Facebook Page"] = {
                "url": str(data["fb_page_url"])
            }

        # total_products -> number
        if "total_products" in data and data["total_products"] is not None:
            properties["Total Products"] = {
                "number": int(data["total_products"])
            }

        # fb_ad_library_link -> url
        if "fb_ad_library_link" in data and data["fb_ad_library_link"]:
            properties["Ad Library"] = {
                "url": str(data["fb_ad_library_link"])
            }

        # --- Legacy schema mappings (pre-2025) ---
        # Only used when new-schema keys are absent

        if "lead_title" not in data and "url" in data and data["url"]:
            properties["URL"] = {
                "title": [{"text": {"content": str(data["url"])}}]
            }

        if "store_name" in data and data["store_name"]:
            properties["Store Name"] = {
                "rich_text": [{"text": {"content": str(data["store_name"])}}]
            }

        if "shopify_detected" in data and "total_products" not in data:
            properties["Shopify"] = {
                "checkbox": bool(data["shopify_detected"])
            }

        if "niche" in data and data["niche"] and "keyword_niche" not in data:
            properties["Niche"] = {
                "multi_select": [{"name": str(data["niche"])}]
            }

        if "trust_score" in data and data["trust_score"] is not None:
            properties["Trust Score"] = {
                "number": int(data["trust_score"])
            }

        if "country" in data and data["country"] and "country_full_name" not in data:
            properties["Country"] = {
                "rich_text": [{"text": {"content": str(data["country"])}}]
            }

        if "store_tech_stack" in data and data["store_tech_stack"]:
            properties["Tech Stack"] = {
                "select": {"name": str(data["store_tech_stack"])}
            }

        if "facebook_followers" in data and data["facebook_followers"] is not None:
            properties["FB Followers"] = {
                "number": int(data["facebook_followers"])
            }

        if "phone" in data and data["phone"]:
            limit = 2000
            phone_str = str(data["phone"])
            truncated = phone_str[:limit]
            properties["Phone Number"] = {
                "type": "rich_text",
                "rich_text": [
                    {
                        "type": "text",
                        "text": {"content": truncated},
                    }
                ],
            }

        return properties

    async def create_raw_page(
        self, properties: dict[str, Any],
    ) -> dict[str, Any]:
        """Create a new Notion page with pre-built properties.

        Unlike ``create_record``, this method does NOT transform the
        properties dict — it sends the supplied properties directly to the
        Notion API.  The caller is responsible for building valid Notion
        property objects.

        Parameters
        ----------
        properties:
            A dict of ``{property_name: property_object}`` in the Notion API
            format (the same structure returned by ``_build_properties``).

        Returns
        -------
        The raw Notion API response.
        """
        unknown = await self.validate_properties(properties)
        if unknown:
            logger.error(
                "Aborting raw page create — %d unknown property name(s): %s",
                len(unknown), ", ".join(unknown),
            )
            raise ValueError(
                f"Unknown Notion property name(s): {', '.join(unknown)}. "
                f"Fix the provided properties or the Notion DB schema."
            )
        body = {
            "parent": {"database_id": self._db_id},
            "properties": properties,
        }
        resp = await self._request_with_retry("POST", "/pages", body=body)
        result = resp.json()
        logger.info("Notion raw page created")
        return result

    async def close(self) -> None:
        """Close the underlying HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None
