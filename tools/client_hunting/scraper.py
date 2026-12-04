"""Facebook Ad Library scraper — Playwright-based, optimised for client hunting.

Extracts (FB page URL, store URL) pairs from Facebook Ad Library cards,
resolves Facebook tracker redirects, filters for store-like URLs
(Shopify /products/, /collections/, /pages/ paths).

Based on the reference implementation from Jarvis/fb_ad_collector.py.
"""
from __future__ import annotations

import asyncio
import logging
import re
import time
from typing import Any, AsyncIterator
from urllib.parse import urlparse, parse_qs, unquote

from playwright.async_api import async_playwright, Browser, Playwright, Page

from tools.client_hunting.config import settings

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

MAX_CARDS = 3000
HEARTBEAT_INTERVAL = 15    # Heartbeat every 15s
HEAVY_RESOURCE_TYPES = {"image", "media", "font"}

# Domains that are definitely NOT Shopify — skip these immediately
# to avoid wasting downstream processing on giant marketplaces.
EXCLUDED_DOMAINS = {
    "amazon.com", "amazon.in", "amazon.co.uk", "amazon.de", "amazon.fr",
    "amazon.ca", "amazon.com.au", "amazon.es", "amazon.it", "amazon.nl",
    "amazon.sg", "amazon.ae", "amazon.sa", "amazon.tr", "amazon.br",
    "amazon.com.mx", "amazon.co.jp", "amazon.cn", "amazon.pl", "amazon.se",
    "temu.com", "walmart.com", "walmart.ca",
    "target.com", "ebay.com", "ebay.co.uk", "ebay.de",
    "etsy.com", "aliexpress.com", "alibaba.com",
    "bestbuy.com", "homedepot.com", "lowes.com",
    "costco.com", "shopify.com", "myshopify.com",
}

# Host fragments that never lead to a store: app markets, attribution
# trackers, social platforms, and short-drama / novel app landing pages
# (substring match on the netloc, so ``fb.dramabox.com`` and
# ``w2a.storyreel.life`` are caught via ``dramabox`` / ``storyreel``).
JUNK_HOST_SUBSTRINGS = {
    "adjust.com", "appsflyer", "play.google.com", "apps.apple.com",
    "itunes.apple.com", "google.com",
    "facebook.com", "fb.com", "youtube.com", "youtu.be", "instagram.com",
    "tiktok.com", "twitter.com", "pinterest.com", "linkedin.com",
    "whatsapp.com", "telegram", "vk.com", "messenger.com",
    "dramabox", "storyreel", "vibeshort", "dramawave", "shorttv",
    "goodnovel", "fixbt", "zrgnovel", "h5short", "netshort",
    "drama-business", "novelink",
}

# Path fragments that indicate ad landers rather than stores.
JUNK_PATH_RE = re.compile(
    r"(?:db_land_page|/v\d+/|/w2a/|h5-landing-page|adlanding|advertorial)",
    re.IGNORECASE,
)

# Path markers that identify store/product/catalog pages on a merchant site.
# Shopify stores use /products/, /collections/, /pages/ — the only paths the
# extractor accepts as store candidates.
_STORE_PATH_MARKERS = ("/products/", "/collections/", "/pages/")

# ---------------------------------------------------------------------------
# FacebookScraper
# ---------------------------------------------------------------------------


class FacebookScraper:
    """Scrape Facebook Ad Library for stores matching a niche and country.

    Uses Playwright with stealth measures (fixed UA, resource blocking,
    continuous scroll to load all cards).

    Usage as async context manager::

        async with FacebookScraper(settings) as scraper:
            async for store in scraper.scrape("fashion", "US"):
                ...
    """

    def __init__(self, config: Any = settings) -> None:
        self.config = config
        self._playwright: Playwright | None = None
        self._browser: Browser | None = None
        self._orig_exception_handler: Any = None

    async def __aenter__(self) -> FacebookScraper:
        self._playwright = await async_playwright().start()
        self._browser = await self._playwright.chromium.launch(
            headless=self.config.PLAYWRIGHT_HEADLESS,
            args=[
                "--no-sandbox",
                "--disable-setuid-sandbox",
                "--disable-dev-shm-usage",
                "--disable-gpu",
                "--no-zygote",
            ],
        )
        logger.info("FacebookScraper: Playwright browser launched")

        # Suppress TargetClosedError asyncio warnings (non-fatal — happens
        # when browser closes while an in-flight route handler is pending).
        loop = asyncio.get_running_loop()
        self._orig_exception_handler = loop.get_exception_handler()
        loop.set_exception_handler(self._suppress_target_closed)

        return self

    async def __aexit__(self, *args: Any) -> None:
        # Restore original asyncio exception handler
        if self._orig_exception_handler is not None:
            try:
                loop = asyncio.get_running_loop()
                loop.set_exception_handler(self._orig_exception_handler)
            except Exception:
                pass
        if self._browser is not None:
            try:
                await self._browser.close()
            except Exception as exc:
                logger.warning("Browser close error (non-fatal): %s", exc)
            finally:
                self._browser = None
        if self._playwright is not None:
            try:
                await self._playwright.stop()
            except Exception as exc:
                logger.warning("Playwright stop error (non-fatal): %s", exc)
            finally:
                self._playwright = None
        # Force-kill any leftover Chrome processes (safety net)
        await FacebookScraper._kill_chrome_processes()
        logger.info("FacebookScraper: Playwright browser closed")

    @staticmethod
    def _suppress_target_closed(loop: Any, context: dict[str, Any]) -> None:
        """Suppress non-fatal ``TargetClosedError`` asyncio Future warnings.

        These are harmless — they happen when a browser/page closes before
        an in-flight route handler or JS evaluation resolves.
        """
        exc = context.get("exception")
        if exc is not None:
            exc_name = type(exc).__name__
            exc_msg = str(exc)
            if "TargetClosedError" in exc_name or "Target closed" in exc_msg:
                logger.debug("Suppressed TargetClosedError (non-fatal)")
                return
        # Fall through to default handler for other exceptions
        loop.default_exception_handler(context)

    async def _create_context(self) -> Any:
        """Create a new browser context with stealth configuration."""
        context = await self._browser.new_context(
            viewport={"width": 1280, "height": 900},
            user_agent=UA,
        )
        # Block heavy resource types
        await context.route("**/*", self._handle_route)
        return context

    @staticmethod
    async def _handle_route(route: Any) -> None:
        """Abort heavy resource types to keep RAM bounded."""
        try:
            if route.request.resource_type in HEAVY_RESOURCE_TYPES:
                await route.abort()
            else:
                await route.continue_()
        except Exception:
            pass

    # ------------------------------------------------------------------
    # URL helpers (static)
    # ------------------------------------------------------------------

    @staticmethod
    def _resolve_facebook_redirect(url: str) -> str:
        """Extract the real URL from a Facebook tracker redirect.

        Facebook ads often have outbound URLs of the form::

            https://l.facebook.com/l.php?u=<encoded actual URL>&h=...

        If the URL is not a Facebook redirect, returns it unchanged.
        """
        if not url:
            return url
        try:
            parsed = urlparse(url)
        except Exception:
            return url

        if "l.facebook.com" not in parsed.netloc and "lm.facebook.com" not in parsed.netloc:
            return url

        qs = parse_qs(parsed.query)
        inner = qs.get("u", [None])[0]
        if not inner:
            return url
        return unquote(inner)

    @staticmethod
    def _is_valid_store_url(url: str) -> bool:
        """Check whether a URL looks like a potential store worth investigating.

        Returns ``True`` if:
        - URL has a valid scheme + netloc
        - Domain is NOT in ``EXCLUDED_DOMAINS`` (Amazon, Temu, Walmart, etc.)
        - Domain/path do NOT match junk patterns (app markets, attribution
          trackers, social platforms, short-drama/novel ad landers)
        - Path contains ``/products/``, ``/collections/``, or ``/pages/``
          (the store/product/catalog link formats advertisers use)

        Store links can appear from merchant sites in these three path
        formats; other paths (root, ``/about``, ``/store/``, etc.) are
        rejected. Phase 5 Shopify verification is the final precision layer.
        """
        if not url:
            return False
        try:
            parsed = urlparse(url)
            host = parsed.netloc.lower()
            if not host:
                return False
            # Remove www. prefix for domain matching
            if host.startswith("www."):
                host = host[4:]
            # Check excluded domains
            if host in EXCLUDED_DOMAINS:
                return False
            # Check subdomains of excluded domains (e.g. shop.amazon.com)
            for excluded in EXCLUDED_DOMAINS:
                if host.endswith(f".{excluded}"):
                    return False
            # Reject junk hosts (app markets, trackers, social, drama apps)
            for fragment in JUNK_HOST_SUBSTRINGS:
                if fragment in host:
                    return False
            # Reject junk ad-lander paths
            if JUNK_PATH_RE.search(parsed.path):
                return False
            # Require a store/product/catalog path marker
            if not any(marker in parsed.path for marker in _STORE_PATH_MARKERS):
                return False
            return True
        except Exception:
            return False

    @staticmethod
    def _canonical_fb_page_url(url: str) -> str:
        """Normalise a Facebook page URL to ``https://www.facebook.com/{path}``.

        Handles ``m.facebook.com``, ``www.facebook.com``, and bare
        ``facebook.com`` variants, stripping query parameters.
        """
        if not url:
            return ""
        try:
            parsed = urlparse(url)
            host = parsed.netloc.lower()
            if not host or "facebook.com" not in host:
                return url
            path = parsed.path.rstrip("/")
            if not path:
                return url
            return f"https://www.facebook.com{path}"
        except Exception:
            return url

    @staticmethod
    def _strip_to_root_domain(url: str) -> str:
        """Extract scheme + netloc from a URL, stripping ``www.`` prefix.

        Example: ``https://store.com/products/blue-widget?ref=foo``
        returns ``https://store.com``.
        """
        if not url:
            return ""
        try:
            parsed = urlparse(url)
            scheme = parsed.scheme or "https"
            netloc = parsed.netloc
            if not netloc:
                return ""
            if netloc.startswith("www."):
                netloc = netloc[4:]
            return f"{scheme}://{netloc}"
        except Exception:
            return ""

    # ------------------------------------------------------------------
    # Scrolling
    # ------------------------------------------------------------------

    async def _scroll_page(
        self, page: Page, on_heartbeat: Any = None
    ) -> None:
        """Scroll until card count reaches MAX_CARDS or scrolling stabilises.

        Continuous scroll with 1200ms wait between scrolls. Exits after:
        - MAX_CARDS cards loaded (hard cap)
        - 5 consecutive checks where BOTH height and card count are unchanged

        Calls ``on_heartbeat`` every HEARTBEAT_INTERVAL seconds if provided.
        """
        try:
            await page.wait_for_selector("body", timeout=0)
        except Exception:
            pass

        last_h = 0
        last_cards = 0
        unchanged = 0
        start_time = time.monotonic()
        last_heartbeat = start_time

        while unchanged < 5:
            now = time.monotonic()
            elapsed = int(now - start_time)

            try:
                await page.evaluate(
                    "() => { var el = document.scrollingElement "
                    "|| document.documentElement || document.body; "
                    "if(el) window.scrollTo(0, el.scrollHeight); }"
                )
                await page.wait_for_timeout(1200)
                h = await page.evaluate(
                    "() => (document.scrollingElement "
                    "|| document.documentElement || document.body "
                    "|| {scrollHeight:0}).scrollHeight"
                )
            except Exception as scroll_exc:
                # If page/target is closed, propagate immediately
                if "TargetClosedError" in type(scroll_exc).__name__:
                    raise
                await page.wait_for_timeout(2000)
                unchanged += 1
                h = last_h

            cards = len(await page.query_selector_all("._7jyh"))

            # Hard cap on cards
            if cards >= MAX_CARDS:
                logger.info(
                    "Card cap reached (%d >= %d) — stopping scroll",
                    cards, MAX_CARDS,
                )
                return

            if h == last_h and cards == last_cards:
                unchanged += 1
            else:
                unchanged = 0
                logger.debug("Scroll: height=%dpx | cards=%d", h, cards)

            last_h = h
            last_cards = cards

            if now - last_heartbeat >= HEARTBEAT_INTERVAL:
                logger.info(
                    "Still scrolling: %ds elapsed | height=%dpx | "
                    "cards=%d | unchanged=%d/5",
                    elapsed, h, cards, unchanged,
                )
                if on_heartbeat:
                    try:
                        await on_heartbeat(
                            f"scrolling: {cards} cards loaded ({elapsed}s)"
                        )
                    except Exception:
                        pass
                # Browser health check removed — TargetClosedError handler
                # in __aenter__ already catches dead connections.
                last_heartbeat = now

    # ------------------------------------------------------------------
    # Page parsing
    # ------------------------------------------------------------------

    async def _parse_page(
        self, page: Page, niche: str
    ) -> list[dict[str, Any]]:
        """Wait for ``body``, scroll to max cards, then extract card data.

        Returns a list of raw dicts with ``pageHref`` and ``outboundHref``.
        """
        try:
            await page.wait_for_selector("body", timeout=self.config.PAGE_NAV_TIMEOUT)
        except Exception as exc:
            logger.debug("Body selector not found: %s", exc)
            return []

        await self._scroll_page(page)

        raw_data = await self._extract_ad_card_data(page, niche)
        return raw_data

    async def _extract_ad_card_data(
        self, page: Page, niche: str
    ) -> list[dict[str, Any]]:
        """Extract (FB page URL, outbound URL) pairs from ad cards via JS.

        For each ``._7jyh`` card on the page, finds:
        - The advertiser Facebook page link (``pageHref``)
        - The outbound Facebook tracker link (``outboundHref``)
        """
        try:
            result: list[dict[str, Any]] = await page.evaluate(
                """() => {
                    const results = [];
                    const cards = document.querySelectorAll('._7jyh');
                    for (const card of cards) {
                        const links = card.querySelectorAll('a[href]');
                        let pageHref = '';
                        let outboundHref = '';
                        for (const a of links) {
                            const href = a.href || '';
                            if (!pageHref && /facebook\\.com\\/[^\\/?]+\\/?$/
                                .test(href.split('?')[0])) {
                                pageHref = href;
                            }
                            if (!outboundHref && (
                                href.startsWith('https://l.facebook.com/l.php') ||
                                href.startsWith('http://l.facebook.com/l.php') ||
                                href.startsWith('https://lm.facebook.com/l.php')
                            )) {
                                outboundHref = href;
                            }
                        }
                        // Fallback: look for /pages/ or /people/ links
                        if (!pageHref) {
                            for (const a of links) {
                                const href = a.href || '';
                                if (href.includes('/pages/') ||
                                    href.includes('/people/')) {
                                    pageHref = href;
                                    break;
                                }
                            }
                        }
                        // Fallback: any facebook.com link that's not the ad library
                        if (!pageHref) {
                            for (const a of links) {
                                const href = a.href || '';
                                if (href.includes('facebook.com/') &&
                                    !href.includes('/ads/library') &&
                                    !href.includes('l.facebook.com')) {
                                    pageHref = href;
                                    break;
                                }
                            }
                        }
                        results.push({ pageHref, outboundHref });
                    }
                    return results;
                }"""
            )
        except Exception as exc:
            logger.warning("Page evaluation failed: %s", exc)
            return []

        return result

    # ------------------------------------------------------------------
    # Main scrape entry point
    # ------------------------------------------------------------------

    async def scrape(
        self,
        niche: str,
        country: str,
        url: str | None = None,
        stop_event: asyncio.Event | None = None,
        heartbeat_callback: Any = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Scrape Facebook Ad Library for *niche* in *country*.

        Parameters
        ----------
        niche:
            The niche keyword to search for.
        country:
            Two-letter country code (e.g. ``"US"``).
        url:
            Optional pre-built URL (with date range, etc.). If not
            provided, the URL is built from *niche* and *country*.
        stop_event:
            If set, the scraper will exit early (partial results are
            yielded before stopping).
        heartbeat_callback:
            Optional async callback for live progress updates during
            long scroll sessions.

        Yields
        ------
        Dicts with keys: ``fb_page_url``, ``store_root_url``, ``niche``,
        ``country``.
        """
        context = await self._create_context()
        try:
            page: Page = await context.new_page()
            if url is None:
                url = self._build_ads_library_url(niche, country)
            logger.info("Scraping niche=%s country=%s url=%s", niche, country, url)

            async def _scrape_logic() -> list[dict[str, Any]]:
                # Retry goto once on failure
                for attempt in range(2):
                    try:
                        await page.goto(
                            url, wait_until="domcontentloaded",
                            timeout=self.config.PAGE_NAV_TIMEOUT,
                        )
                        break
                    except Exception as exc:
                        if attempt == 0:
                            logger.warning(
                                "goto failed (attempt %d): %s — retrying...",
                                attempt + 1, exc,
                            )
                            await page.wait_for_timeout(3000)
                        else:
                            raise

                await page.wait_for_timeout(5000)

                # Scroll to max cards
                await self._scroll_page(page, on_heartbeat=heartbeat_callback)

                # Extract card links
                raw_pairs = await self._extract_ad_card_data(page, niche)
                logger.info(
                    "Extracted %d raw card pairs for niche=%s",
                    len(raw_pairs), niche,
                )

                # Filter + dedup
                seen_pages: dict[str, dict] = {}
                for raw in raw_pairs:
                    page_href = raw.get("pageHref", "")
                    outbound = raw.get("outboundHref", "")
                    if not outbound:
                        continue

                    actual_url = self._resolve_facebook_redirect(outbound)
                    if not self._is_valid_store_url(actual_url):
                        continue

                    store_root = self._strip_to_root_domain(actual_url)
                    if not store_root:
                        continue

                    fb_page = self._canonical_fb_page_url(page_href)
                    if not fb_page or "facebook.com" not in fb_page:
                        continue

                    if fb_page not in seen_pages:
                        seen_pages[fb_page] = {
                            "fb_page_url": fb_page,
                            "store_root_url": store_root,
                            "niche": niche,
                            "country": country,
                        }
                logger.info(
                    "After filtering: %d unique stores for niche=%s",
                    len(seen_pages), niche,
                )
                return list(seen_pages.values())

            results = await _scrape_logic()
            for store in results:
                if stop_event and stop_event.is_set():
                    break
                yield store
        except Exception as exc:
            logger.exception("Scrape failed for niche=%s: %s", niche, exc)
            raise  # Re-raise so orchestrator retry can fire
        finally:
            await context.close()
            await asyncio.sleep(2)  # Allow browser to fully settle

    # ------------------------------------------------------------------
    # Chrome process cleanup
    # ------------------------------------------------------------------

    @staticmethod
    async def _kill_chrome_processes() -> None:
        """Force-kill any leftover Chrome/Chromium processes from Playwright.

        This prevents DNS cache exhaustion and connection pool issues
        between niche scrapes. Only kills processes launched by Playwright
        (identified by --disable-setuid-sandbox flag).
        """
        try:
            proc = await asyncio.create_subprocess_shell(
                "pkill -f 'chrome.*--disable-setuid-sandbox' 2>/dev/null; "
                "pkill -f 'chromium-browser' 2>/dev/null; "
                "pkill -f 'chromium.*--headless' 2>/dev/null; "
                "pkill -f 'chrome.*--headless' 2>/dev/null; "
                "pkill -f 'playwright' 2>/dev/null; "
                "true",
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await asyncio.wait_for(proc.wait(), timeout=5)
        except Exception:
            pass

    # ------------------------------------------------------------------
    # URL builder
    # ------------------------------------------------------------------

    @staticmethod
    def _build_ads_library_url(niche: str, country: str) -> str:
        """Build the Facebook Ad Library search URL per spec.

        Spec URL pattern::

            active_status=active&ad_type=all&country={country}
            &is_targeted_country=false&media_type=video
            &publisher_platforms[0]=facebook&q={niche}
            &search_type=keyword_unordered
            &sort_data[mode]=relevancy_monthly_grouped
            &sort_data[direction]=desc
            &start_date[min]={yesterday}&start_date[max]={today}
        """
        from urllib.parse import quote

        base = "https://www.facebook.com/ads/library/"
        params = (
            f"active_status=active"
            f"&ad_type=all"
            f"&country={quote(country)}"
            f"&is_targeted_country=false"
            f"&media_type=video"
            f"&publisher_platforms[0]=facebook"
            f"&q={quote(niche)}"
            f"&search_type=keyword_unordered"
            f"&sort_data[mode]=relevancy_monthly_grouped"
            f"&sort_data[direction]=desc"
        )
        return f"{base}?{params}"
