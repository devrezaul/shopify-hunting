"""Shopify store detection – simple boolean check.

Returns ``True`` / ``False`` whether a given URL is a Shopify-powered store.
Used by the client-hunting pipeline to decide whether to process a store further.
"""
from __future__ import annotations

import logging

import httpx

logger = logging.getLogger(__name__)

_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/125.0.0.0 Safari/537.36"
)


class ShopifyVerifier:
    """Detect whether a given URL is a Shopify-powered store.

    Returns a simple boolean.  Used by the pipeline to decide whether
    to process a store further.
    """

    def __init__(self) -> None:
        self._client: httpx.AsyncClient | None = None

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(10.0),
                follow_redirects=True,
                headers={"User-Agent": _UA},
            )
        return self._client

    async def verify(self, url: str) -> bool:
        """Return ``True`` if *url* is a Shopify store, ``False`` otherwise.

        Uses multiple detection methods:

        * **X-ShopId** response header
        * ``<meta name="generator" content="Shopify" />``
        * ``cdn.shopify.com`` assets in page source
        * ``/admin`` redirect chain containing Shopify

        Any single positive indicator is enough to return ``True``.
        """
        client = await self._get_client()

        # --- Method 1: X-ShopId response header --------------------------------
        try:
            head_resp = await client.head(url)
            if "x-shopid" in {k.lower() for k in head_resp.headers}:
                return True
        except Exception as exc:
            logger.debug("X-ShopId check failed for %s: %s", url, exc)

        # --- Method 2 & 3: page body checks (meta generator + CDN assets) ------
        try:
            get_resp = await client.get(url)
            html = get_resp.text

            # Method 2: <meta name="generator" content="Shopify" />
            if (
                'content="shopify' in html.lower()
                and 'name="generator"' in html.lower()
            ):
                return True

            # Method 3: cdn.shopify.com in page source
            if "cdn.shopify.com" in html:
                return True

        except Exception as exc:
            logger.debug("GET %s failed: %s", url, exc)

        # --- Method 4: /admin redirect containing Shopify -----------------------
        try:
            admin_url = url.rstrip("/") + "/admin"
            admin_resp = await client.get(admin_url)
            if any("shopify" in (r.url.host or "") for r in admin_resp.history) or (
                "shopify" in (admin_resp.url.host or "")
            ):
                return True
        except Exception as exc:
            logger.debug("/admin check failed for %s: %s", url, exc)

        return False

    async def close(self) -> None:
        """Close the underlying HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None
